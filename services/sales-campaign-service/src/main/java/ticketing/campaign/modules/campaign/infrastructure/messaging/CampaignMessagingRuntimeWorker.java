package ticketing.campaign.modules.campaign.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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
 * Reliable outbox relay ({@code FOR UPDATE SKIP LOCKED}, awaited Kafka/SQS ACKs, exponential
 * backoff, optional Kafka relay toggle for Debezium coexistence) and SQS FIFO consumers for {@code
 * campaign-replies.fifo} and {@code campaign-commands.fifo}.
 */
public final class CampaignMessagingRuntimeWorker {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(CampaignMessagingRuntimeWorker.class);
  private static final long KAFKA_ACK_TIMEOUT_SECONDS = 5L;

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final SpringDataCampaignOutboxRepository outboxRepository;
  private final SpringDataSalesCampaignRepository campaignRepository;
  private final SpringDataCampaignOfferRepository offerRepository;
  private final TransactionRunner transactions;
  private final CompleteCampaignActivationHandler completeActivationHandler;
  private final CloseCampaignHandler closeCampaignHandler;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String commandsQueueName;
  private final String repliesQueueName;
  private final String catalogRepliesQueueName;
  private final String eventsTopic;
  private final ConcurrentHashMap<String, String> queueUrlCache = new ConcurrentHashMap<>();
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(3);

  public CampaignMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      SpringDataCampaignOutboxRepository outboxRepository,
      SpringDataSalesCampaignRepository campaignRepository,
      SpringDataCampaignOfferRepository offerRepository,
      TransactionRunner transactions,
      CompleteCampaignActivationHandler completeActivationHandler,
      CloseCampaignHandler closeCampaignHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String repliesQueueName,
      String catalogRepliesQueueName,
      String eventsTopic) {
    this.enabled = enabled;
    this.kafkaRelayEnabled = kafkaRelayEnabled;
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
    this.clock = Objects.requireNonNull(clock, "clock required");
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
    executor.scheduleWithFixedDelay(this::relayOutboxSafe, 300, 300, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::pollRepliesSafe, 400, 400, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::pollCommandsSafe, 450, 450, TimeUnit.MILLISECONDS);
    LOGGER.info(
        "CampaignMessagingRuntimeWorker started (outbox + {} + {})",
        repliesQueueName,
        commandsQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  private void relayOutboxSafe() {
    try {
      relayOutbox();
    } catch (Throwable ex) {
      LOGGER.warn("Campaign outbox relay cycle error: {}", ex.getMessage());
    }
  }

  private void pollRepliesSafe() {
    try {
      pollReplies();
    } catch (Throwable ex) {
      LOGGER.warn("Campaign reply poll cycle error: {}", ex.getMessage());
    }
  }

  private void pollCommandsSafe() {
    try {
      pollCommands();
    } catch (Throwable ex) {
      LOGGER.warn("Campaign command poll cycle error: {}", ex.getMessage());
    }
  }

  public void relayOutbox() {
    transactions.execute(
        () -> {
          Instant now = clock.instant();
          List<CampaignOutboxJpaEntity> pending =
              kafkaRelayEnabled
                  ? outboxRepository.findClaimableBatch(now)
                  : outboxRepository.findClaimableSqsBatch(now);
          for (CampaignOutboxJpaEntity row : pending) {
            boolean isSqs = "SQS".equalsIgnoreCase(row.getDestinationType());
            if (!isSqs && !kafkaRelayEnabled) {
              continue;
            }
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

              if (isSqs) {
                String queue = normalizeFifoQueue(row.getTopicOrQueue());
                sqsClient.sendMessage(
                    SendMessageRequest.builder()
                        .queueUrl(queueUrl(queue))
                        .messageGroupId(row.getPartitionOrGroupKey())
                        .messageDeduplicationId(row.getId().toString())
                        .messageBody(body)
                        .build());
              } else {
                kafkaTemplate
                    .send(eventsTopic, row.getPartitionOrGroupKey(), body)
                    .get(KAFKA_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
              }
              row.markPublished(clock.instant());
              outboxRepository.save(row);
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
              row.recordFailure(clock.instant());
              outboxRepository.save(row);
              return null;
            } catch (JsonProcessingException
                | ExecutionException
                | TimeoutException
                | RuntimeException ex) {
              LOGGER.warn("Campaign outbox relay error id={}: {}", row.getId(), ex.getMessage());
              row.recordFailure(clock.instant());
              outboxRepository.save(row);
            }
          }
          return null;
        });
  }

  public void pollReplies() {
    try {
      String qUrl = queueUrl(repliesQueueName);
      List<Message> messages =
          sqsClient
              .receiveMessage(
                  ReceiveMessageRequest.builder()
                      .queueUrl(qUrl)
                      .maxNumberOfMessages(10)
                      .waitTimeSeconds(1)
                      .build())
              .messages();
      for (Message msg : messages) {
        if (handleReply(msg.messageId(), msg.body())) {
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
                      .maxNumberOfMessages(10)
                      .waitTimeSeconds(1)
                      .build())
              .messages();
      for (Message msg : messages) {
        if (handleCommand(msg.messageId(), msg.body())) {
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

  private boolean handleReply(String sqsMessageId, String body) {
    try {
      JsonNode node = objectMapper.readTree(body);
      String replyType = node.path("replyType").asText("");
      if (!"CampaignActivationAck".equals(replyType)) {
        return true;
      }
      UUID campaignId = UUID.fromString(node.path("aggregateId").asText());
      String participant = node.path("participant").asText("INVENTORY");
      UUID opId = parseUuidOrDerived(node.path("operationId").asText(""), sqsMessageId + ":op");
      UUID msgId =
          parseUuidOrDerived(
              node.path("messageId").asText(""),
              (sqsMessageId != null && !sqsMessageId.isBlank())
                  ? sqsMessageId
                  : (replyType + ":" + campaignId + ":" + participant + ":" + opId));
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
          new CompleteCampaignActivationCommand(campaignId, revision, participant, msgId, opId));
      return true;
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.warn("Malformed campaign reply left for DLQ redrive: {}", ex.getMessage());
      return false;
    } catch (RuntimeException ex) {
      LOGGER.warn("Transient failure handling campaign reply (will retry): {}", ex.getMessage());
      return false;
    }
  }

  private boolean handleCommand(String sqsMessageId, String body) {
    try {
      JsonNode root = objectMapper.readTree(body);
      String type = root.path("commandType").asText(root.path("eventType").asText(""));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      String rawOpId = root.path("operationId").asText("");
      UUID opId =
          parseUuidOrDerived(
              rawOpId,
              (sqsMessageId != null && !sqsMessageId.isBlank()) ? sqsMessageId + ":op" : body);
      String opIdStr = opId.toString();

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
          SalesCampaignJpaEntity entity =
              transactions.execute(() -> campaignRepository.findById(campId).orElse(null));
          if (entity != null
              && ("ACTIVATING".equals(entity.getStatus()) || "ACTIVE".equals(entity.getStatus()))) {
            closeCampaignHandler.handle(new CloseCampaignCommand(campId, reason, opId));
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
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.warn("Malformed campaign command left for DLQ redrive: {}", ex.getMessage());
      return false;
    } catch (RuntimeException ex) {
      LOGGER.warn("Transient failure handling campaign command (will retry): {}", ex.getMessage());
      return false;
    }
  }

  private String queueUrl(String queueName) {
    return queueUrlCache.computeIfAbsent(
        queueName,
        name ->
            sqsClient.getQueueUrl(GetQueueUrlRequest.builder().queueName(name).build()).queueUrl());
  }

  private static String normalizeFifoQueue(String raw) {
    if (raw != null && raw.endsWith(".fifo")) {
      String prefix = raw.substring(0, raw.length() - 5).replace('.', '-');
      return prefix + ".fifo";
    }
    return raw;
  }

  private static UUID parseUuidOrDerived(String raw, String fallbackSeed) {
    try {
      if (raw != null && !raw.isBlank()) {
        return UUID.fromString(raw.trim());
      }
    } catch (IllegalArgumentException ex) {
      LOGGER.debug("Invalid UUID '{}'; deriving deterministic fallback UUID", raw);
    }
    return UUID.nameUUIDFromBytes(fallbackSeed.getBytes(StandardCharsets.UTF_8));
  }
}
