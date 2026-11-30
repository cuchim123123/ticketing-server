package ticketing.campaign.modules.campaign.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import ticketing.campaign.modules.campaign.application.commands.closecampaign.CloseCampaignCommand;
import ticketing.campaign.modules.campaign.application.commands.closecampaign.CloseCampaignHandler;
import ticketing.campaign.modules.campaign.application.commands.completecampaignactivation.CompleteCampaignActivationCommand;
import ticketing.campaign.modules.campaign.application.commands.completecampaignactivation.CompleteCampaignActivationHandler;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignOfferJpaEntity;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignOutboxJpaEntity;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SalesCampaignJpaEntity;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOfferRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOutboxRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataSalesCampaignRepository;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

/**
 * Production outbox relay (SQS FIFO + Kafka) and SQS FIFO consumers for {@code
 * campaign-replies.fifo} (activation barrier ACKs) and {@code campaign-commands.fifo} (performance
 * cancellation barrier {@code CancelPerformanceCampaigns}).
 */
public final class CampaignMessagingRuntimeWorker {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(CampaignMessagingRuntimeWorker.class);

  private final boolean enabled;
  private final SpringDataCampaignOutboxRepository outboxRepository;
  private final SpringDataSalesCampaignRepository campaignRepository;
  private final SpringDataCampaignOfferRepository offerRepository;
  private final TransactionRunner transactions;
  private final CompleteCampaignActivationHandler completeActivationHandler;
  private final CloseCampaignHandler closeCampaignHandler;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final String commandsQueueName;
  private final String repliesQueueName;
  private final String catalogRepliesQueueName;
  private final String eventsTopic;
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(3);

  public CampaignMessagingRuntimeWorker(
      boolean enabled,
      SpringDataCampaignOutboxRepository outboxRepository,
      SpringDataSalesCampaignRepository campaignRepository,
      SpringDataCampaignOfferRepository offerRepository,
      TransactionRunner transactions,
      CompleteCampaignActivationHandler completeActivationHandler,
      CloseCampaignHandler closeCampaignHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      String commandsQueueName,
      String repliesQueueName,
      String catalogRepliesQueueName,
      String eventsTopic) {
    this.enabled = enabled;
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.campaignRepository =
        Objects.requireNonNull(campaignRepository, "campaignRepository required");
    this.offerRepository = Objects.requireNonNull(offerRepository, "offerRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.completeActivationHandler =
        Objects.requireNonNull(completeActivationHandler, "completeActivationHandler required");
    this.closeCampaignHandler =
        Objects.requireNonNull(closeCampaignHandler, "closeCampaignHandler required");
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.commandsQueueName =
        Objects.requireNonNull(commandsQueueName, "commandsQueueName required");
    this.repliesQueueName = Objects.requireNonNull(repliesQueueName, "repliesQueueName required");
    this.catalogRepliesQueueName =
        Objects.requireNonNull(catalogRepliesQueueName, "catalogRepliesQueueName required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::relayOutbox, 300, 300, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::pollReplies, 400, 400, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::pollCommands, 450, 450, TimeUnit.MILLISECONDS);
    LOGGER.info(
        "CampaignMessagingRuntimeWorker started (outbox + {} + {})",
        repliesQueueName,
        commandsQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  public void relayOutbox() {
    List<CampaignOutboxJpaEntity> pending =
        transactions.execute(
            () -> outboxRepository.findTop25ByStatusOrderByOccurredAtAsc("PENDING"));
    for (CampaignOutboxJpaEntity row : pending) {
      try {
        Map<String, Object> env = new LinkedHashMap<>();
        env.put("eventId", row.getId().toString());
        env.put("commandType", row.getEventType());
        env.put("eventType", row.getEventType());
        env.put("aggregateId", row.getAggregateId().toString());
        env.put(
            "operationId",
            row.getOperationId() != null
                ? row.getOperationId().toString()
                : row.getId().toString());
        env.put("payload", objectMapper.readTree(row.getPayloadJson()));
        String body = objectMapper.writeValueAsString(env);

        if ("SQS".equalsIgnoreCase(row.getDestinationType())) {
          String queue = normalizeFifoQueue(row.getTopicOrQueue());
          sqsClient.sendMessage(
              SendMessageRequest.builder()
                  .queueUrl(queueUrl(queue))
                  .messageGroupId(row.getPartitionOrGroupKey())
                  .messageDeduplicationId(row.getId().toString())
                  .messageBody(body)
                  .build());
        } else {
          kafkaTemplate.send(eventsTopic, row.getPartitionOrGroupKey(), body);
        }
        transactions.execute(
            () -> {
              row.markPublished();
              outboxRepository.save(row);
              return null;
            });
      } catch (JsonProcessingException | RuntimeException ex) {
        LOGGER.warn("Campaign outbox relay error id={}: {}", row.getId(), ex.getMessage());
      }
    }
  }

  public void pollReplies() {
    try {
      String qUrl = queueUrl(repliesQueueName);
      List<Message> messages =
          sqsClient
              .receiveMessage(
                  ReceiveMessageRequest.builder()
                      .queueUrl(qUrl)
                      .maxNumberOfMessages(5)
                      .waitTimeSeconds(1)
                      .build())
              .messages();
      for (Message msg : messages) {
        if (handleReply(msg.body())) {
          sqsClient.deleteMessage(
              DeleteMessageRequest.builder()
                  .queueUrl(qUrl)
                  .receiptHandle(msg.receiptHandle())
                  .build());
        }
      }
    } catch (SdkException ex) {
      LOGGER.warn("Campaign reply poll error: {}", ex.getMessage());
    }
  }

  public void pollCommands() {
    try {
      String qUrl = queueUrl(commandsQueueName);
      List<Message> messages =
          sqsClient
              .receiveMessage(
                  ReceiveMessageRequest.builder()
                      .queueUrl(qUrl)
                      .maxNumberOfMessages(5)
                      .waitTimeSeconds(1)
                      .build())
              .messages();
      for (Message msg : messages) {
        if (handleCommand(msg.body())) {
          sqsClient.deleteMessage(
              DeleteMessageRequest.builder()
                  .queueUrl(qUrl)
                  .receiptHandle(msg.receiptHandle())
                  .build());
        }
      }
    } catch (SdkException ex) {
      LOGGER.warn("Campaign command poll error: {}", ex.getMessage());
    }
  }

  private boolean handleReply(String body) {
    try {
      JsonNode node = objectMapper.readTree(body);
      String replyType = node.path("replyType").asText("");
      if (!"CampaignActivationAck".equals(replyType)) {
        return true;
      }
      UUID campaignId = UUID.fromString(node.path("aggregateId").asText());
      String participant = node.path("participant").asText("INVENTORY");
      UUID opId = parseUuidOrRandom(node.path("operationId").asText(""));
      long revision = node.path("revision").asLong(0L);
      if (revision <= 0L) {
        revision =
            transactions.execute(
                () ->
                    campaignRepository
                        .findById(campaignId)
                        .map(SalesCampaignJpaEntity::getRevision)
                        .orElse(1L));
      }
      completeActivationHandler.handle(
          new CompleteCampaignActivationCommand(
              campaignId, revision, participant, UUID.randomUUID(), opId));
      return true;
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.warn("Ignoring malformed campaign reply: {}", ex.getMessage());
      return true;
    }
  }

  private boolean handleCommand(String body) {
    try {
      JsonNode root = objectMapper.readTree(body);
      String type = root.path("commandType").asText(root.path("eventType").asText(""));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      String opIdStr = root.path("operationId").asText(UUID.randomUUID().toString());
      UUID opId = parseUuidOrRandom(opIdStr);

      if ("CancelPerformanceCampaigns".equals(type)
          || "PerformanceCancellationBarrier".equals(type)) {
        UUID perfId = UUID.fromString(payload.path("performanceId").asText());
        String reason = payload.path("reason").asText("PERFORMANCE_CANCELLED");
        Set<UUID> campaignIds =
            transactions.execute(
                () -> {
                  Set<UUID> ids = new LinkedHashSet<>();
                  for (CampaignOfferJpaEntity offer : offerRepository.findByPerformanceId(perfId)) {
                    ids.add(offer.getCampaignId());
                  }
                  return ids;
                });
        for (UUID campId : campaignIds) {
          try {
            SalesCampaignJpaEntity entity =
                transactions.execute(() -> campaignRepository.findById(campId).orElse(null));
            if (entity != null
                && ("ACTIVATING".equals(entity.getStatus())
                    || "ACTIVE".equals(entity.getStatus()))) {
              closeCampaignHandler.handle(new CloseCampaignCommand(campId, reason, opId));
            }
          } catch (RuntimeException ex) {
            LOGGER.warn(
                "Could not close campaign {} for cancelled perf {}: {}",
                campId,
                perfId,
                ex.getMessage());
          }
        }
        Map<String, Object> ack = new LinkedHashMap<>();
        ack.put("replyType", "CancellationBarrierAck");
        ack.put("aggregateId", perfId.toString());
        ack.put("participant", "CAMPAIGN");
        ack.put("operationId", opIdStr);
        ack.put("sealedReservationCount", 0);
        sqsClient.sendMessage(
            SendMessageRequest.builder()
                .queueUrl(queueUrl(catalogRepliesQueueName))
                .messageGroupId(perfId.toString())
                .messageDeduplicationId("cancel-ack-camp-" + perfId + "-" + opIdStr)
                .messageBody(objectMapper.writeValueAsString(ack))
                .build());
        return true;
      }
      return true;
    } catch (JsonProcessingException | IllegalArgumentException | SdkException ex) {
      LOGGER.warn("Campaign command handling error: {}", ex.getMessage());
      return true;
    }
  }

  private String queueUrl(String queueName) {
    return sqsClient
        .getQueueUrl(GetQueueUrlRequest.builder().queueName(queueName).build())
        .queueUrl();
  }

  private static String normalizeFifoQueue(String raw) {
    if (raw != null && raw.endsWith(".fifo")) {
      String prefix = raw.substring(0, raw.length() - 5).replace('.', '-');
      return prefix + ".fifo";
    }
    return raw;
  }

  private static UUID parseUuidOrRandom(String raw) {
    try {
      return UUID.fromString(raw);
    } catch (IllegalArgumentException ex) {
      return UUID.randomUUID();
    }
  }
}
