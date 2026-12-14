package ticketing.catalog.modules.performance.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import ticketing.catalog.modules.performance.application.commands.completeperformancepublication.CompletePerformancePublicationCommand;
import ticketing.catalog.modules.performance.application.commands.completeperformancepublication.CompletePerformancePublicationHandler;
import ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack.RecordCancellationBarrierAckCommand;
import ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack.RecordCancellationBarrierAckHandler;
import ticketing.catalog.modules.performance.application.commands.recordreschedulebarrierack.RecordRescheduleBarrierAckCommand;
import ticketing.catalog.modules.performance.application.commands.recordreschedulebarrierack.RecordRescheduleBarrierAckHandler;
import ticketing.catalog.modules.performance.domain.exceptions.PerformanceDomainException;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.CatalogInboxDeadLetterJpaEntity;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.CatalogKafkaOutboxCursorJpaEntity;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.CatalogKafkaOutboxJpaEntity;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.CatalogOutboxGroupCursorJpaEntity;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.CatalogOutboxJpaEntity;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.CatalogSchedulerLeaseJpaEntity;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.PerformanceUuidGenerator;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogInboxDeadLetterRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogInboxGroupBarrierRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogInboxRetryStateRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogKafkaOutboxCursorRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogKafkaOutboxRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogOutboxGroupCursorRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogOutboxRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogSchedulerLeaseRepository;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

/**
 * Production Catalog runtime worker (AUD-01, AUD-02, AUD-03, AUD-04, AUD-05):
 *
 * <ul>
 *   <li>3-phase per-group cursor SQS + Kafka outbox relay without holding DB locks across broker
 *       RPCs, with cached SQS queue URLs and Kafka retention pruning.
 *   <li>SQS FIFO batch consumer requesting {@code MESSAGE_GROUP_ID}, short-circuiting same-group
 *       tail messages with visibility reset, quarantining poison prerequisites via {@code
 *       inbox_group_barriers}, and failing closed on unrecognized reply types.
 * </ul>
 */
public final class CatalogMessagingRuntimeWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(CatalogMessagingRuntimeWorker.class);
  private static final long KAFKA_ACK_TIMEOUT_SECONDS = 5L;
  private static final Duration OUTBOX_GROUP_LEASE = Duration.ofSeconds(20);
  private static final Duration KAFKA_RETENTION = Duration.ofDays(7);
  private static final long LEASE_SECONDS = 25L;
  private static final int MAX_GROUPS_PER_POLL = 16;
  private static final int MAX_ROWS_PER_GROUP = 25;
  private static final int MAX_OUTBOX_ATTEMPTS = 20;
  private static final int MAX_INBOX_TRANSIENT_ATTEMPTS = 15;
  private static final String LEASE_KAFKA_PRUNE = "catalog-kafka-outbox-prune";

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final SpringDataCatalogOutboxRepository outboxRepository;
  private final SpringDataCatalogOutboxGroupCursorRepository sqsCursorRepository;
  private final SpringDataCatalogKafkaOutboxRepository kafkaOutboxRepository;
  private final SpringDataCatalogKafkaOutboxCursorRepository kafkaCursorRepository;
  private final SpringDataCatalogInboxGroupBarrierRepository groupBarrierRepository;
  private final SpringDataCatalogInboxRetryStateRepository retryStateRepository;
  private final SpringDataCatalogInboxDeadLetterRepository deadLetterRepository;
  private final SpringDataCatalogSchedulerLeaseRepository leaseRepository;
  private final TransactionRunner transactions;
  private final CompletePerformancePublicationHandler completePublicationHandler;
  private final RecordCancellationBarrierAckHandler recordBarrierAckHandler;
  private final Optional<RecordRescheduleBarrierAckHandler> recordRescheduleBarrierAckHandler;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String repliesQueueName;
  private final String eventsTopic;
  private final String instanceId = "catalog-" + PerformanceUuidGenerator.nextUuidV7();
  private final Map<String, String> queueUrlCache = new ConcurrentHashMap<>();
  private final ScheduledExecutorService executor = new ScheduledThreadPoolExecutor(3);

  private record ClaimedSqsGroup(
      String groupKey,
      long lastPublishedSeq,
      long fenceToken,
      int attemptCount,
      List<CatalogOutboxJpaEntity> rows) {}

  private record ClaimedKafkaGroup(
      String groupKey,
      long lastPublishedSeq,
      long fenceToken,
      int attemptCount,
      List<CatalogKafkaOutboxJpaEntity> rows) {}

  private enum InboundDisposition {
    SUCCEEDED,
    TRANSIENT_FAILURE,
    PERMANENT_POISON
  }

  private record InboundOutcome(
      InboundDisposition disposition, UUID messageId, String replyType, String reason) {}

  public CatalogMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      SpringDataCatalogOutboxRepository outboxRepository,
      SpringDataCatalogOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataCatalogKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataCatalogKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataCatalogInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataCatalogInboxRetryStateRepository retryStateRepository,
      SpringDataCatalogInboxDeadLetterRepository deadLetterRepository,
      SpringDataCatalogSchedulerLeaseRepository leaseRepository,
      TransactionRunner transactions,
      CompletePerformancePublicationHandler completePublicationHandler,
      RecordCancellationBarrierAckHandler recordBarrierAckHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String repliesQueueName,
      String eventsTopic) {
    this(
        enabled,
        kafkaRelayEnabled,
        outboxRepository,
        sqsCursorRepository,
        kafkaOutboxRepository,
        kafkaCursorRepository,
        groupBarrierRepository,
        retryStateRepository,
        deadLetterRepository,
        leaseRepository,
        transactions,
        completePublicationHandler,
        recordBarrierAckHandler,
        null,
        sqsClient,
        kafkaTemplate,
        objectMapper,
        clock,
        repliesQueueName,
        eventsTopic);
  }

  public CatalogMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      SpringDataCatalogOutboxRepository outboxRepository,
      SpringDataCatalogOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataCatalogKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataCatalogKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataCatalogInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataCatalogInboxRetryStateRepository retryStateRepository,
      SpringDataCatalogInboxDeadLetterRepository deadLetterRepository,
      SpringDataCatalogSchedulerLeaseRepository leaseRepository,
      TransactionRunner transactions,
      CompletePerformancePublicationHandler completePublicationHandler,
      RecordCancellationBarrierAckHandler recordBarrierAckHandler,
      RecordRescheduleBarrierAckHandler recordRescheduleBarrierAckHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String repliesQueueName,
      String eventsTopic) {
    this.enabled = enabled;
    this.kafkaRelayEnabled = kafkaRelayEnabled;
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.sqsCursorRepository =
        Objects.requireNonNull(sqsCursorRepository, "sqsCursorRepository required");
    this.kafkaOutboxRepository =
        Objects.requireNonNull(kafkaOutboxRepository, "kafkaOutboxRepository required");
    this.kafkaCursorRepository =
        Objects.requireNonNull(kafkaCursorRepository, "kafkaCursorRepository required");
    this.groupBarrierRepository =
        Objects.requireNonNull(groupBarrierRepository, "groupBarrierRepository required");
    this.retryStateRepository =
        Objects.requireNonNull(retryStateRepository, "retryStateRepository required");
    this.deadLetterRepository =
        Objects.requireNonNull(deadLetterRepository, "deadLetterRepository required");
    this.leaseRepository = Objects.requireNonNull(leaseRepository, "leaseRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.completePublicationHandler =
        Objects.requireNonNull(completePublicationHandler, "completePublicationHandler required");
    this.recordBarrierAckHandler =
        Objects.requireNonNull(recordBarrierAckHandler, "recordBarrierAckHandler required");
    this.recordRescheduleBarrierAckHandler = Optional.ofNullable(recordRescheduleBarrierAckHandler);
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
    executor.scheduleWithFixedDelay(
        this::pruneKafkaOutboxSafe, 60_000, 300_000, TimeUnit.MILLISECONDS);
    LOGGER.info(
        "CatalogMessagingRuntimeWorker started holder={} (3-phase outbox + {} consumer)",
        instanceId,
        repliesQueueName);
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

  private void pruneKafkaOutboxSafe() {
    try {
      pruneKafkaOutbox();
    } catch (Throwable ex) {
      LOGGER.warn("Catalog kafka_outbox_events prune error: {}", ex.getMessage());
    }
  }

  public void relayOutbox() {
    relaySqsGroups();
    if (kafkaRelayEnabled) {
      relayKafkaGroups();
    }
  }

  private void relaySqsGroups() {
    Instant claimNow = clock.instant();
    List<ClaimedSqsGroup> claimed =
        transactions.execute(
            () -> {
              List<CatalogOutboxGroupCursorJpaEntity> cursors =
                  sqsCursorRepository.claimReadyGroups(
                      instanceId, claimNow, claimNow.plus(OUTBOX_GROUP_LEASE), MAX_GROUPS_PER_POLL);
              List<ClaimedSqsGroup> groups = new ArrayList<>(cursors.size());
              for (CatalogOutboxGroupCursorJpaEntity cursor : cursors) {
                List<CatalogOutboxJpaEntity> rows =
                    outboxRepository.findContiguousPendingForGroup(
                        cursor.getGroupKey(),
                        cursor.getLastPublishedSeq(),
                        cursor.getLastIssuedSeq(),
                        MAX_ROWS_PER_GROUP);
                groups.add(
                    new ClaimedSqsGroup(
                        cursor.getGroupKey(),
                        cursor.getLastPublishedSeq(),
                        cursor.getFenceToken(),
                        cursor.getAttemptCount(),
                        rows));
              }
              return groups;
            });

    for (ClaimedSqsGroup group : claimed) {
      long expectedSeq = group.lastPublishedSeq() + 1L;
      long ackedSeq = group.lastPublishedSeq();
      String failureMessage = null;
      for (CatalogOutboxJpaEntity row : group.rows()) {
        if (row.getGroupSequence() != expectedSeq) {
          failureMessage =
              "Outbox group_sequence gap detected expected="
                  + expectedSeq
                  + " actual="
                  + row.getGroupSequence();
          break;
        }
        try {
          String body =
              buildEnvelope(
                  row.getId(),
                  row.getEventType(),
                  row.getAggregateId(),
                  row.getOperationId(),
                  row.getPayloadJson());
          String queue = normalizeFifoQueue(row.getTopicOrQueue());
          sqsClient.sendMessage(
              SendMessageRequest.builder()
                  .queueUrl(queueUrl(queue))
                  .messageGroupId(row.getPartitionOrGroupKey())
                  .messageDeduplicationId(row.getId().toString())
                  .messageBody(body)
                  .build());
          ackedSeq = row.getGroupSequence();
          expectedSeq++;
        } catch (JsonProcessingException | RuntimeException ex) {
          failureMessage =
              ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
          LOGGER.warn(
              "Catalog SQS outbox relay error group={} id={} seq={}: {}",
              group.groupKey(),
              row.getId(),
              row.getGroupSequence(),
              failureMessage);
          break;
        }
      }
      final long finalAckedSeq = ackedSeq;
      final String finalError = failureMessage;
      Instant finishNow = clock.instant();
      transactions.execute(
          () -> {
            if (finalAckedSeq > group.lastPublishedSeq()) {
              outboxRepository.markPublishedUpTo(group.groupKey(), finalAckedSeq, finishNow);
            }
            if (finalError == null) {
              sqsCursorRepository.completeGroupBatch(
                  group.groupKey(), group.fenceToken(), finalAckedSeq, finishNow);
            } else {
              Instant nextAt = finishNow.plus(computeBackoff(group.attemptCount() + 1));
              sqsCursorRepository.recordGroupFailure(
                  group.groupKey(),
                  group.fenceToken(),
                  finalAckedSeq,
                  nextAt,
                  truncate(finalError, 512),
                  MAX_OUTBOX_ATTEMPTS);
            }
            return null;
          });
    }
  }

  private void relayKafkaGroups() {
    Instant claimNow = clock.instant();
    List<ClaimedKafkaGroup> claimed =
        transactions.execute(
            () -> {
              List<CatalogKafkaOutboxCursorJpaEntity> cursors =
                  kafkaCursorRepository.claimReadyGroups(
                      instanceId, claimNow, claimNow.plus(OUTBOX_GROUP_LEASE), MAX_GROUPS_PER_POLL);
              List<ClaimedKafkaGroup> groups = new ArrayList<>(cursors.size());
              for (CatalogKafkaOutboxCursorJpaEntity cursor : cursors) {
                List<CatalogKafkaOutboxJpaEntity> rows =
                    kafkaOutboxRepository.findContiguousRange(
                        cursor.getGroupKey(),
                        cursor.getLastPublishedSeq(),
                        cursor.getLastIssuedSeq(),
                        MAX_ROWS_PER_GROUP);
                groups.add(
                    new ClaimedKafkaGroup(
                        cursor.getGroupKey(),
                        cursor.getLastPublishedSeq(),
                        cursor.getFenceToken(),
                        cursor.getAttemptCount(),
                        rows));
              }
              return groups;
            });

    for (ClaimedKafkaGroup group : claimed) {
      long expectedSeq = group.lastPublishedSeq() + 1L;
      long ackedSeq = group.lastPublishedSeq();
      String failureMessage = null;
      for (CatalogKafkaOutboxJpaEntity row : group.rows()) {
        if (row.getGroupSequence() != expectedSeq) {
          failureMessage =
              "Kafka outbox group_sequence gap detected expected="
                  + expectedSeq
                  + " actual="
                  + row.getGroupSequence();
          break;
        }
        try {
          String body =
              buildEnvelope(
                  row.getId(),
                  row.getEventType(),
                  row.getAggregateId(),
                  row.getOperationId(),
                  row.getPayloadJson());
          String targetTopic =
              (row.getTopic() == null || row.getTopic().isBlank()) ? eventsTopic : row.getTopic();
          kafkaTemplate
              .send(targetTopic, row.getPartitionKey(), body)
              .get(KAFKA_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
          ackedSeq = row.getGroupSequence();
          expectedSeq++;
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          failureMessage = "Interrupted during Kafka publish";
          break;
        } catch (JsonProcessingException
            | ExecutionException
            | TimeoutException
            | RuntimeException ex) {
          failureMessage =
              ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
          LOGGER.warn(
              "Catalog Kafka outbox relay error group={} id={} seq={}: {}",
              group.groupKey(),
              row.getId(),
              row.getGroupSequence(),
              failureMessage);
          break;
        }
      }
      final long finalAckedSeq = ackedSeq;
      final String finalError = failureMessage;
      Instant finishNow = clock.instant();
      transactions.execute(
          () -> {
            if (finalAckedSeq > group.lastPublishedSeq()) {
              kafkaOutboxRepository.markPublishedUpTo(group.groupKey(), finalAckedSeq, finishNow);
            }
            if (finalError == null) {
              kafkaCursorRepository.completeGroupBatch(
                  group.groupKey(), group.fenceToken(), finalAckedSeq, finishNow);
            } else {
              Instant nextAt = finishNow.plus(computeBackoff(group.attemptCount() + 1));
              kafkaCursorRepository.recordGroupFailure(
                  group.groupKey(),
                  group.fenceToken(),
                  finalAckedSeq,
                  nextAt,
                  truncate(finalError, 512),
                  MAX_OUTBOX_ATTEMPTS);
            }
            return null;
          });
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
                      .messageSystemAttributeNames(MessageSystemAttributeName.MESSAGE_GROUP_ID)
                      .maxNumberOfMessages(10)
                      .waitTimeSeconds(1)
                      .build())
              .messages();
      Set<String> failedGroups = new HashSet<>();
      Set<String> quarantinedInBatch = new HashSet<>();
      for (Message msg : messages) {
        String groupId = extractGroupId(msg);
        if (failedGroups.contains(groupId)) {
          resetMessageVisibility(qUrl, msg);
          continue;
        }
        if (quarantinedInBatch.contains(groupId) || isGroupQuarantined(groupId)) {
          stageDependentDeadLetter(repliesQueueName, groupId, msg);
          deleteMessage(qUrl, msg);
          continue;
        }
        InboundOutcome outcome = handleReply(msg);
        if (outcome.disposition() == InboundDisposition.SUCCEEDED) {
          deleteMessage(qUrl, msg);
        } else if (outcome.disposition() == InboundDisposition.PERMANENT_POISON) {
          quarantinePoisonMessage(repliesQueueName, groupId, outcome, msg.body());
          quarantinedInBatch.add(groupId);
          deleteMessage(qUrl, msg);
        } else {
          int attempts = recordTransientFailure(outcome.messageId(), groupId, outcome.reason());
          if (attempts >= MAX_INBOX_TRANSIENT_ATTEMPTS) {
            quarantinePoisonMessage(repliesQueueName, groupId, outcome, msg.body());
            quarantinedInBatch.add(groupId);
            deleteMessage(qUrl, msg);
          } else {
            failedGroups.add(groupId);
          }
        }
      }
    } catch (SdkException ex) {
      LOGGER.warn("Catalog reply poll error: {}", ex.getMessage());
    }
  }

  public void pruneKafkaOutbox() {
    if (tryAcquireOrRenewLease(LEASE_KAFKA_PRUNE).isEmpty()) {
      return;
    }
    Instant cutoff = clock.instant().minus(KAFKA_RETENTION);
    int deleted =
        transactions.execute(
            () ->
                kafkaRelayEnabled
                    ? kafkaOutboxRepository.pruneRelayedBefore(cutoff)
                    : kafkaOutboxRepository.pruneCdcBefore(cutoff));
    if (deleted > 0) {
      LOGGER.info("Pruned {} expired catalog kafka_outbox_events rows", deleted);
    }
  }

  private InboundOutcome handleReply(Message msg) {
    UUID msgId =
        UUID.nameUUIDFromBytes(
            (msg.messageId() != null ? msg.messageId() : msg.body())
                .getBytes(StandardCharsets.UTF_8));
    String replyType = "UNKNOWN";
    try {
      JsonNode node = objectMapper.readTree(msg.body());
      replyType = node.path("replyType").asText("");
      UUID perfId = UUID.fromString(node.path("aggregateId").asText());
      String participant = node.path("participant").asText("INVENTORY");
      UUID opId = parseUuidOrDerived(node.path("operationId").asText(""), msg.messageId() + ":op");
      msgId =
          parseUuidOrDerived(
              node.path("messageId").asText(node.path("eventId").asText("")),
              replyType + ":" + perfId + ":" + participant + ":" + opId);

      if ("PublicationAck".equals(replyType)) {
        completePublicationHandler.handle(
            new CompletePerformancePublicationCommand(perfId, msgId, opId, participant));
        return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, replyType, null);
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
        return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, replyType, null);
      } else if ("RescheduleBarrierAck".equals(replyType)) {
        if (recordRescheduleBarrierAckHandler.isPresent()) {
          recordRescheduleBarrierAckHandler
              .get()
              .handle(new RecordRescheduleBarrierAckCommand(perfId, participant, msgId, opId));
        }
        return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, replyType, null);
      } else {
        LOGGER.error(
            "Unrecognized catalog replyType={} (failing closed -> quarantining group)", replyType);
        return new InboundOutcome(
            InboundDisposition.PERMANENT_POISON,
            msgId,
            replyType.isBlank() ? "MISSING_REPLY_TYPE" : replyType,
            "UNRECOGNIZED_REPLY_TYPE:" + replyType);
      }
    } catch (JsonProcessingException | IllegalArgumentException | PerformanceDomainException ex) {
      LOGGER.error("Permanent malformed catalog reply type={}: {}", replyType, ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.PERMANENT_POISON, msgId, replyType, truncate(ex.getMessage(), 512));
    } catch (RuntimeException ex) {
      LOGGER.warn(
          "Transient failure handling catalog reply type={} (will retry): {}",
          replyType,
          ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.TRANSIENT_FAILURE, msgId, replyType, truncate(ex.getMessage(), 512));
    }
  }

  private boolean isGroupQuarantined(String groupId) {
    return Boolean.TRUE.equals(
        transactions.execute(() -> groupBarrierRepository.isGroupQuarantined(groupId)));
  }

  private int recordTransientFailure(UUID messageId, String groupId, String reason) {
    Instant now = clock.instant();
    return transactions.execute(
        () ->
            retryStateRepository.incrementAttempt(messageId, groupId, truncate(reason, 512), now));
  }

  private void quarantinePoisonMessage(
      String queueName, String groupId, InboundOutcome outcome, String payloadJson) {
    Instant now = clock.instant();
    UUID deadLetterId = PerformanceUuidGenerator.nextUuidV7();
    String reason = outcome.reason() != null ? outcome.reason() : "POISON_REPLY";
    transactions.execute(
        () -> {
          groupBarrierRepository.quarantineGroup(
              groupId, outcome.messageId(), outcome.replyType(), reason, now);
          deadLetterRepository.saveAndFlush(
              new CatalogInboxDeadLetterJpaEntity(
                  deadLetterId,
                  outcome.messageId(),
                  groupId,
                  outcome.replyType(),
                  payloadJson,
                  reason,
                  now));
          return null;
        });
    forwardToDlqBestEffort(queueName, groupId, outcome.messageId(), payloadJson);
  }

  private void stageDependentDeadLetter(String queueName, String groupId, Message msg) {
    Instant now = clock.instant();
    UUID msgId =
        UUID.nameUUIDFromBytes(
            (msg.messageId() != null ? msg.messageId() : msg.body())
                .getBytes(StandardCharsets.UTF_8));
    String replyType = "DEPENDENT_ON_QUARANTINED_GROUP";
    try {
      JsonNode node = objectMapper.readTree(msg.body());
      replyType = node.path("replyType").asText("DEPENDENT_ON_QUARANTINED_GROUP");
    } catch (JsonProcessingException ex) {
      LOGGER.debug(
          "Could not parse dependent catalog dead-letter group={}: {}", groupId, ex.getMessage());
    }
    final String finalReplyType = replyType;
    UUID deadLetterId = PerformanceUuidGenerator.nextUuidV7();
    transactions.execute(
        () -> {
          deadLetterRepository.saveAndFlush(
              new CatalogInboxDeadLetterJpaEntity(
                  deadLetterId,
                  msgId,
                  groupId,
                  finalReplyType,
                  msg.body(),
                  "PREREQUISITE_GROUP_QUARANTINED",
                  now));
          return null;
        });
    forwardToDlqBestEffort(queueName, groupId, msgId, msg.body());
  }

  private void forwardToDlqBestEffort(
      String mainQueueName, String groupId, UUID messageId, String body) {
    if (mainQueueName == null || !mainQueueName.endsWith(".fifo")) {
      return;
    }
    String dlqName = mainQueueName.substring(0, mainQueueName.length() - 5) + "-dlq.fifo";
    try {
      sqsClient.sendMessage(
          SendMessageRequest.builder()
              .queueUrl(queueUrl(dlqName))
              .messageGroupId(groupId)
              .messageDeduplicationId("dlq-" + messageId)
              .messageBody(body)
              .build());
    } catch (RuntimeException ex) {
      LOGGER.debug(
          "DLQ forward skipped for queue={} messageId={}: {}", dlqName, messageId, ex.getMessage());
    }
  }

  private void resetMessageVisibility(String qUrl, Message msg) {
    try {
      sqsClient.changeMessageVisibility(
          ChangeMessageVisibilityRequest.builder()
              .queueUrl(qUrl)
              .receiptHandle(msg.receiptHandle())
              .visibilityTimeout(0)
              .build());
    } catch (RuntimeException ex) {
      LOGGER.warn(
          "Failed to reset visibility timeout for msg={}: {}", msg.messageId(), ex.getMessage());
    }
  }

  private void deleteMessage(String qUrl, Message msg) {
    sqsClient.deleteMessage(
        DeleteMessageRequest.builder().queueUrl(qUrl).receiptHandle(msg.receiptHandle()).build());
  }

  private String extractGroupId(Message msg) {
    if (msg.attributes() != null) {
      String attr = msg.attributes().get(MessageSystemAttributeName.MESSAGE_GROUP_ID);
      if (attr != null && !attr.isBlank()) {
        return attr;
      }
    }
    return "default:" + (msg.messageId() != null ? msg.messageId() : "unknown");
  }

  private String buildEnvelope(
      UUID eventId, String eventType, UUID aggregateId, UUID operationId, String payloadJson)
      throws JsonProcessingException {
    Map<String, Object> env = new LinkedHashMap<>();
    env.put("eventId", eventId.toString());
    env.put("commandType", eventType);
    env.put("eventType", eventType);
    env.put("aggregateId", aggregateId.toString());
    env.put("operationId", operationId != null ? operationId.toString() : eventId.toString());
    env.put("payload", objectMapper.readTree(payloadJson));
    return objectMapper.writeValueAsString(env);
  }

  private OptionalLong tryAcquireOrRenewLease(String leaseName) {
    Instant now = clock.instant();
    return transactions.execute(
        () -> {
          Optional<CatalogSchedulerLeaseJpaEntity> existing =
              leaseRepository.findByLeaseNameForUpdate(leaseName);
          if (existing.isEmpty()) {
            leaseRepository.saveAndFlush(
                new CatalogSchedulerLeaseJpaEntity(
                    leaseName, instanceId, now.plusSeconds(LEASE_SECONDS), now, 1L));
            return OptionalLong.of(1L);
          }
          CatalogSchedulerLeaseJpaEntity lease = existing.get();
          if (instanceId.equals(lease.getOwnerId()) || !lease.getExpiresAt().isAfter(now)) {
            long fence = lease.renew(instanceId, now.plusSeconds(LEASE_SECONDS), now);
            leaseRepository.saveAndFlush(lease);
            return OptionalLong.of(fence);
          }
          return OptionalLong.empty();
        });
  }

  private String queueUrl(String queueName) {
    return queueUrlCache.computeIfAbsent(
        queueName,
        name ->
            sqsClient.getQueueUrl(GetQueueUrlRequest.builder().queueName(name).build()).queueUrl());
  }

  private static Duration computeBackoff(int attempts) {
    long millis = Math.min(30_000L, 500L * (1L << Math.min(6, Math.max(0, attempts - 1))));
    return Duration.ofMillis(millis);
  }

  private static String truncate(String raw, int max) {
    if (raw == null) {
      return "";
    }
    return raw.length() <= max ? raw : raw.substring(0, max);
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
