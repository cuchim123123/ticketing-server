package ticketing.catalog.modules.performance.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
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
import ticketing.catalog.modules.performance.application.commands.completeperformancepublication.CompletePerformancePublicationCommand;
import ticketing.catalog.modules.performance.application.commands.completeperformancepublication.CompletePerformancePublicationHandler;
import ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack.RecordCancellationBarrierAckCommand;
import ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack.RecordCancellationBarrierAckHandler;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.CatalogOutboxJpaEntity;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogOutboxRepository;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

/**
 * Production outbox relay (SQS FIFO commands + Kafka events) and {@code catalog-replies.fifo}
 * consumer automatically completing publication barriers and 5-participant cancellation barriers.
 */
public final class CatalogMessagingRuntimeWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(CatalogMessagingRuntimeWorker.class);

  private final boolean enabled;
  private final SpringDataCatalogOutboxRepository outboxRepository;
  private final TransactionRunner transactions;
  private final CompletePerformancePublicationHandler completePublicationHandler;
  private final RecordCancellationBarrierAckHandler recordBarrierAckHandler;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final String repliesQueueName;
  private final String eventsTopic;
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(2);

  public CatalogMessagingRuntimeWorker(
      boolean enabled,
      SpringDataCatalogOutboxRepository outboxRepository,
      TransactionRunner transactions,
      CompletePerformancePublicationHandler completePublicationHandler,
      RecordCancellationBarrierAckHandler recordBarrierAckHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      String repliesQueueName,
      String eventsTopic) {
    this.enabled = enabled;
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.completePublicationHandler =
        Objects.requireNonNull(completePublicationHandler, "completePublicationHandler required");
    this.recordBarrierAckHandler =
        Objects.requireNonNull(recordBarrierAckHandler, "recordBarrierAckHandler required");
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.repliesQueueName = Objects.requireNonNull(repliesQueueName, "repliesQueueName required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::relayOutbox, 300, 300, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::pollReplies, 400, 400, TimeUnit.MILLISECONDS);
    LOGGER.info(
        "CatalogMessagingRuntimeWorker started (outbox relay + {} consumer)", repliesQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  public void relayOutbox() {
    List<CatalogOutboxJpaEntity> pending =
        transactions.execute(
            () -> outboxRepository.findTop25ByStatusOrderByOccurredAtAsc("PENDING"));
    for (CatalogOutboxJpaEntity row : pending) {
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
        transactions.run(
            () -> {
              row.markPublished();
              outboxRepository.save(row);
            });
      } catch (JsonProcessingException | RuntimeException ex) {
        LOGGER.warn("Catalog outbox relay error id={}: {}", row.getId(), ex.getMessage());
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
      LOGGER.warn("Catalog reply poll error: {}", ex.getMessage());
    }
  }

  private boolean handleReply(String body) {
    try {
      JsonNode node = objectMapper.readTree(body);
      String replyType = node.path("replyType").asText("");
      UUID perfId = UUID.fromString(node.path("aggregateId").asText());
      String participant = node.path("participant").asText("INVENTORY");
      UUID opId = parseUuidOrRandom(node.path("operationId").asText(""));
      UUID msgId = UUID.randomUUID();

      if ("PublicationAck".equals(replyType)) {
        completePublicationHandler.handle(
            new CompletePerformancePublicationCommand(perfId, msgId, opId, participant));
      } else if ("CancellationBarrierAck".equals(replyType)) {
        int sealedCount =
            node.has("sealedReservationIds") && node.get("sealedReservationIds").isArray()
                ? node.get("sealedReservationIds").size()
                : node.path("sealedReservationCount").asInt(0);
        recordBarrierAckHandler.handle(
            new RecordCancellationBarrierAckCommand(perfId, participant, msgId, opId, sealedCount));
      }
      return true;
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.warn("Ignoring malformed catalog reply: {}", ex.getMessage());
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
