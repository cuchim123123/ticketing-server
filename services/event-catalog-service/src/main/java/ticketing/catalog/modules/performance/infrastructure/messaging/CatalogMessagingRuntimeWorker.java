package ticketing.catalog.modules.performance.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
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
import ticketing.catalog.modules.performance.application.commands.completeperformancepublication.CompletePerformancePublicationCommand;
import ticketing.catalog.modules.performance.application.commands.completeperformancepublication.CompletePerformancePublicationHandler;
import ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack.RecordCancellationBarrierAckCommand;
import ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack.RecordCancellationBarrierAckHandler;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.CatalogOutboxJpaEntity;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogOutboxRepository;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

/**
 * Reliable outbox relay ({@code FOR UPDATE SKIP LOCKED}, awaited Kafka/SQS ACKs, exponential
 * backoff, optional Kafka relay toggle for Debezium coexistence) and {@code catalog-replies.fifo}
 * consumer with deterministic SQS {@code messageId} inbox deduplication and non-deletion on
 * transient failure.
 */
public final class CatalogMessagingRuntimeWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(CatalogMessagingRuntimeWorker.class);
  private static final long KAFKA_ACK_TIMEOUT_SECONDS = 5L;

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final SpringDataCatalogOutboxRepository outboxRepository;
  private final TransactionRunner transactions;
  private final CompletePerformancePublicationHandler completePublicationHandler;
  private final RecordCancellationBarrierAckHandler recordBarrierAckHandler;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String repliesQueueName;
  private final String eventsTopic;
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(2);

  public CatalogMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      SpringDataCatalogOutboxRepository outboxRepository,
      TransactionRunner transactions,
      CompletePerformancePublicationHandler completePublicationHandler,
      RecordCancellationBarrierAckHandler recordBarrierAckHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String repliesQueueName,
      String eventsTopic) {
    this.enabled = enabled;
    this.kafkaRelayEnabled = kafkaRelayEnabled;
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.completePublicationHandler =
        Objects.requireNonNull(completePublicationHandler, "completePublicationHandler required");
    this.recordBarrierAckHandler =
        Objects.requireNonNull(recordBarrierAckHandler, "recordBarrierAckHandler required");
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.repliesQueueName = Objects.requireNonNull(repliesQueueName, "repliesQueueName required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::relayOutboxSafe, 300, 300, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::pollRepliesSafe, 400, 400, TimeUnit.MILLISECONDS);
    LOGGER.info(
        "CatalogMessagingRuntimeWorker started (outbox relay + {} consumer)", repliesQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  private void relayOutboxSafe() {
    try {
      relayOutbox();
    } catch (Throwable ex) {
      LOGGER.warn("Catalog outbox relay cycle error: {}", ex.getMessage());
    }
  }

  private void pollRepliesSafe() {
    try {
      pollReplies();
    } catch (Throwable ex) {
      LOGGER.warn("Catalog reply poll cycle error: {}", ex.getMessage());
    }
  }

  public void relayOutbox() {
    transactions.run(
        () -> {
          Instant now = clock.instant();
          List<CatalogOutboxJpaEntity> pending =
              kafkaRelayEnabled
                  ? outboxRepository.findClaimableBatch(now)
                  : outboxRepository.findClaimableSqsBatch(now);
          for (CatalogOutboxJpaEntity row : pending) {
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
              return;
            } catch (JsonProcessingException
                | ExecutionException
                | TimeoutException
                | RuntimeException ex) {
              LOGGER.warn("Catalog outbox relay error id={}: {}", row.getId(), ex.getMessage());
              row.recordFailure(clock.instant());
              outboxRepository.save(row);
            }
          }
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
                      .maxNumberOfMessages(5)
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
      LOGGER.warn("Catalog reply poll error: {}", ex.getMessage());
    }
  }

  private boolean handleReply(String sqsMessageId, String body) {
    try {
      JsonNode node = objectMapper.readTree(body);
      String replyType = node.path("replyType").asText("");
      UUID perfId = UUID.fromString(node.path("aggregateId").asText());
      String participant = node.path("participant").asText("INVENTORY");
      UUID opId = parseUuidOrDerived(node.path("operationId").asText(""), sqsMessageId + ":op");
      UUID msgId =
          parseUuidOrDerived(
              node.path("messageId").asText(""),
              (sqsMessageId != null && !sqsMessageId.isBlank())
                  ? sqsMessageId
                  : (replyType + ":" + perfId + ":" + participant + ":" + opId));

      if ("PublicationAck".equals(replyType)) {
        completePublicationHandler.handle(
            new CompletePerformancePublicationCommand(perfId, msgId, opId, participant));
      } else if ("CancellationBarrierAck".equals(replyType)) {
        List<UUID> sealedIds = new ArrayList<>();
        if (node.has("sealedReservationIds") && node.get("sealedReservationIds").isArray()) {
          for (JsonNode idNode : node.get("sealedReservationIds")) {
            try {
              sealedIds.add(UUID.fromString(idNode.asText()));
            } catch (IllegalArgumentException ignored) {
              LOGGER.warn("Ignoring malformed sealedReservationId {}", idNode.asText());
            }
          }
        }
        int sealedCount =
            !sealedIds.isEmpty() ? sealedIds.size() : node.path("sealedReservationCount").asInt(0);
        recordBarrierAckHandler.handle(
            new RecordCancellationBarrierAckCommand(
                perfId, participant, msgId, opId, sealedCount, sealedIds));
      }
      return true;
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.warn("Malformed catalog reply left for DLQ redrive: {}", ex.getMessage());
      return false;
    } catch (RuntimeException ex) {
      LOGGER.warn("Transient failure handling catalog reply (will retry): {}", ex.getMessage());
      return false;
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
