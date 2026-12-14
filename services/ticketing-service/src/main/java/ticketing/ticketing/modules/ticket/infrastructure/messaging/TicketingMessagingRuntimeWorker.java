package ticketing.ticketing.modules.ticket.infrastructure.messaging;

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
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementCommand;
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementHandler;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateCommand;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsCommand;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsHandler;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateCommand;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.domain.aggregates.BookingEntitlement;
import ticketing.ticketing.modules.ticket.domain.exceptions.TicketingDomainException;
import ticketing.ticketing.modules.ticket.infrastructure.crypto.UuidTicketingIdGenerator;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxDeadLetterRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxGroupBarrierRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxRetryStateRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingKafkaOutboxCursorRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingKafkaOutboxRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingOutboxGroupCursorRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingOutboxRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingSchedulerLeaseRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.TicketingInboxDeadLetterJpaEntity;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.TicketingKafkaOutboxCursorJpaEntity;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.TicketingKafkaOutboxJpaEntity;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.TicketingOutboxGroupCursorJpaEntity;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.TicketingOutboxJpaEntity;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.TicketingSchedulerLeaseJpaEntity;
import ticketing.ticketing.sharedkernel.transaction.TransactionRunner;

/**
 * Production Ticketing runtime worker (AUD-01, AUD-02, AUD-03, AUD-04, AUD-05, AUD-06):
 *
 * <ul>
 *   <li>3-phase per-group cursor outbox relay (SQS FIFO + optional Kafka relay when Debezium CDC is
 *       disabled) with zero DB locks held during broker RPCs.
 *   <li>SQS FIFO batch consumer requesting {@code MESSAGE_GROUP_ID}, short-circuiting same-group
 *       tail messages on failure with visibility reset, quarantining poison prerequisites via
 *       {@code inbox_group_barriers}, failing closed on unknown commands, and delegating atomic
 *       inbox insertion to command handlers inside their domain commit transactions.
 *   <li>Fenced DB-leased CREATED-entitlement recovery and Kafka outbox retention pruning.
 * </ul>
 */
public final class TicketingMessagingRuntimeWorker {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(TicketingMessagingRuntimeWorker.class);
  private static final long LEASE_SECONDS = 25L;
  private static final long STALE_CREATED_SECONDS = 15L;
  private static final Duration OUTBOX_GROUP_LEASE = Duration.ofSeconds(20);
  private static final Duration KAFKA_RETENTION = Duration.ofDays(7);
  private static final int MAX_GROUPS_PER_POLL = 16;
  private static final int MAX_ROWS_PER_GROUP = 25;
  private static final int MAX_OUTBOX_ATTEMPTS = 20;
  private static final int MAX_INBOX_TRANSIENT_ATTEMPTS = 15;
  private static final String LEASE_CREATED_RECOVERY = "ticketing-created-recovery";
  private static final String LEASE_KAFKA_PRUNE = "ticketing-kafka-outbox-prune";

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final SpringDataTicketingOutboxRepository outboxRepository;
  private final SpringDataTicketingOutboxGroupCursorRepository sqsCursorRepository;
  private final SpringDataTicketingKafkaOutboxRepository kafkaOutboxRepository;
  private final SpringDataTicketingKafkaOutboxCursorRepository kafkaCursorRepository;
  private final SpringDataTicketingInboxGroupBarrierRepository groupBarrierRepository;
  private final SpringDataTicketingInboxRetryStateRepository retryStateRepository;
  private final SpringDataTicketingInboxDeadLetterRepository deadLetterRepository;
  private final SpringDataTicketingSchedulerLeaseRepository leaseRepository;
  private final TicketingRepository ticketingRepository;
  private final TransactionRunner transactions;
  private final RegisterPerformanceGateHandler registerGateHandler;
  private final IssueTicketsHandler issueTicketsHandler;
  private final BlockBookingEntitlementHandler blockEntitlementHandler;
  private final ClosePerformanceGateHandler closeGateHandler;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String commandsQueueName;
  private final String catalogRepliesQueueName;
  private final String eventsTopic;
  private final String instanceId = "ticketing-" + UuidTicketingIdGenerator.nextUuidV7();
  private final Map<String, String> queueUrlCache = new ConcurrentHashMap<>();
  private final ScheduledExecutorService executor = new ScheduledThreadPoolExecutor(4);

  private record ClaimedSqsGroup(
      String groupKey,
      long lastPublishedSeq,
      long fenceToken,
      int attemptCount,
      List<TicketingOutboxJpaEntity> rows) {}

  private record ClaimedKafkaGroup(
      String groupKey,
      long lastPublishedSeq,
      long fenceToken,
      int attemptCount,
      List<TicketingKafkaOutboxJpaEntity> rows) {}

  private enum InboundDisposition {
    SUCCEEDED,
    TRANSIENT_FAILURE,
    PERMANENT_POISON
  }

  private record InboundOutcome(
      InboundDisposition disposition, UUID messageId, String commandType, String reason) {}

  public TicketingMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      SpringDataTicketingOutboxRepository outboxRepository,
      SpringDataTicketingOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataTicketingKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataTicketingKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataTicketingInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataTicketingInboxRetryStateRepository retryStateRepository,
      SpringDataTicketingInboxDeadLetterRepository deadLetterRepository,
      SpringDataTicketingSchedulerLeaseRepository leaseRepository,
      TicketingRepository ticketingRepository,
      TransactionRunner transactions,
      RegisterPerformanceGateHandler registerGateHandler,
      IssueTicketsHandler issueTicketsHandler,
      BlockBookingEntitlementHandler blockEntitlementHandler,
      ClosePerformanceGateHandler closeGateHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String catalogRepliesQueueName,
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
    this.ticketingRepository =
        Objects.requireNonNull(ticketingRepository, "ticketingRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.registerGateHandler =
        Objects.requireNonNull(registerGateHandler, "registerGateHandler required");
    this.issueTicketsHandler =
        Objects.requireNonNull(issueTicketsHandler, "issueTicketsHandler required");
    this.blockEntitlementHandler =
        Objects.requireNonNull(blockEntitlementHandler, "blockEntitlementHandler required");
    this.closeGateHandler = Objects.requireNonNull(closeGateHandler, "closeGateHandler required");
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.commandsQueueName =
        Objects.requireNonNull(commandsQueueName, "commandsQueueName required");
    this.catalogRepliesQueueName =
        Objects.requireNonNull(catalogRepliesQueueName, "catalogRepliesQueueName required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(
        () -> runGuarded("outbox", this::relayOutbox), 250, 250, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        () -> runGuarded("commands", this::pollCommands), 300, 300, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        () -> runGuarded("created-recovery", this::reconcileStaleCreatedEntitlements),
        5000,
        5000,
        TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        () -> runGuarded("kafka-prune", this::pruneKafkaOutbox),
        60_000,
        300_000,
        TimeUnit.MILLISECONDS);
    LOGGER.info(
        "TicketingMessagingRuntimeWorker started holder={} (3-phase outbox kafkaRelay={} + {} + recovery)",
        instanceId,
        kafkaRelayEnabled,
        commandsQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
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
              List<TicketingOutboxGroupCursorJpaEntity> cursors =
                  sqsCursorRepository.claimReadyGroups(
                      instanceId, claimNow, claimNow.plus(OUTBOX_GROUP_LEASE), MAX_GROUPS_PER_POLL);
              List<ClaimedSqsGroup> groups = new ArrayList<>(cursors.size());
              for (TicketingOutboxGroupCursorJpaEntity cursor : cursors) {
                List<TicketingOutboxJpaEntity> rows =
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
      for (TicketingOutboxJpaEntity row : group.rows()) {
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
              "Ticketing SQS outbox relay error group={} id={} seq={}: {}",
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
              List<TicketingKafkaOutboxCursorJpaEntity> cursors =
                  kafkaCursorRepository.claimReadyGroups(
                      instanceId, claimNow, claimNow.plus(OUTBOX_GROUP_LEASE), MAX_GROUPS_PER_POLL);
              List<ClaimedKafkaGroup> groups = new ArrayList<>(cursors.size());
              for (TicketingKafkaOutboxCursorJpaEntity cursor : cursors) {
                List<TicketingKafkaOutboxJpaEntity> rows =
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
      for (TicketingKafkaOutboxJpaEntity row : group.rows()) {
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
          kafkaTemplate.send(targetTopic, row.getPartitionKey(), body).get(5, TimeUnit.SECONDS);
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
              "Ticketing Kafka outbox relay error group={} id={} seq={}: {}",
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

  public void pollCommands() {
    try {
      String qUrl = queueUrl(commandsQueueName);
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
          stageDependentDeadLetter(commandsQueueName, groupId, msg);
          deleteMessage(qUrl, msg);
          continue;
        }

        InboundOutcome outcome = handleCommand(msg);
        if (outcome.disposition() == InboundDisposition.SUCCEEDED) {
          deleteMessage(qUrl, msg);
        } else if (outcome.disposition() == InboundDisposition.PERMANENT_POISON) {
          quarantinePoisonMessage(commandsQueueName, groupId, outcome, msg.body());
          quarantinedInBatch.add(groupId);
          deleteMessage(qUrl, msg);
        } else {
          int attempts = recordTransientFailure(outcome.messageId(), groupId, outcome.reason());
          if (attempts >= MAX_INBOX_TRANSIENT_ATTEMPTS) {
            quarantinePoisonMessage(commandsQueueName, groupId, outcome, msg.body());
            quarantinedInBatch.add(groupId);
            deleteMessage(qUrl, msg);
          } else {
            failedGroups.add(groupId);
          }
        }
      }
    } catch (SdkException ex) {
      LOGGER.warn("Ticketing commands poll error: {}", ex.getMessage());
    }
  }

  public void reconcileStaleCreatedEntitlements() {
    OptionalLong fence = tryAcquireOrRenewLease(LEASE_CREATED_RECOVERY);
    if (fence.isEmpty()) {
      return;
    }
    Instant deadline = clock.instant().plusSeconds(LEASE_SECONDS - 5L);
    Instant cutoff = clock.instant().minusSeconds(STALE_CREATED_SECONDS);
    List<BookingEntitlement> stale =
        transactions.execute(
            () -> ticketingRepository.findCreatedEntitlementsOlderThan(cutoff, 50));
    for (BookingEntitlement ent : stale) {
      if (!clock.instant().isBefore(deadline)) {
        break;
      }
      try {
        issueTicketsHandler.verifyAndPromoteCreatedEntitlement(
            ent.bookingId(),
            ent.performanceId(),
            ent.expectedQuantity(),
            UUID.nameUUIDFromBytes(("recover:" + ent.bookingId()).getBytes(StandardCharsets.UTF_8)),
            null);
      } catch (RuntimeException ex) {
        LOGGER.debug(
            "Deferred CREATED entitlement recovery booking={}: {}",
            ent.bookingId(),
            ex.getMessage());
      }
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
      LOGGER.info("Pruned {} expired ticketing kafka_outbox_events rows", deleted);
    }
  }

  private InboundOutcome handleCommand(Message msg) {
    UUID msgId =
        UUID.nameUUIDFromBytes(
            (msg.messageId() != null ? msg.messageId() : msg.body())
                .getBytes(StandardCharsets.UTF_8));
    String type = "UNKNOWN";
    try {
      JsonNode root = objectMapper.readTree(msg.body());
      type = root.path("commandType").asText(root.path("eventType").asText(""));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      String rawEventId = root.path("eventId").asText("");
      String rawOpId = root.path("operationId").asText("");
      msgId = deterministicMessageId(msg.messageId(), rawEventId, type, rawOpId, msg.body());
      UUID opId = parseOrDeriveUuid(rawOpId, msgId);

      switch (type) {
        case "RegisterPerformanceGate", "PerformancePublicationRequested" -> {
          UUID perfId = requireUuid(payload, "performanceId");
          Instant opensAt = requireInstant(payload, "checkInOpensAt");
          Instant closesAt = requireInstant(payload, "checkInClosesAt");
          boolean cancelEnabled = payload.path("cancellationEnabled").asBoolean(true);
          Instant cancelDeadline =
              payload.hasNonNull("cancellationDeadline")
                      && !payload.get("cancellationDeadline").asText().isBlank()
                  ? Instant.parse(payload.get("cancellationDeadline").asText())
                  : null;
          registerGateHandler.handle(
              new RegisterPerformanceGateCommand(
                  perfId, opensAt, closesAt, cancelEnabled, cancelDeadline, msgId, opId));
          sendCatalogReply("PublicationAck", perfId, opId, "pub-ack-tkt-");
          return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, type, null);
        }
        case "IssueTickets" -> {
          UUID bookingId = requireUuid(payload, "bookingId");
          UUID perfId = requireUuid(payload, "performanceId");
          UUID customerId = requireUuid(payload, "customerId");
          List<IssueTicketsCommand.TicketLine> lines = parseLines(payload);
          UUID fallbackCat =
              payload.hasNonNull("categoryId") && !payload.get("categoryId").asText().isBlank()
                  ? UUID.fromString(payload.get("categoryId").asText())
                  : null;
          int fallbackQty = payload.path("quantity").asInt(0);
          issueTicketsHandler.handle(
              new IssueTicketsCommand(
                  bookingId, perfId, fallbackCat, customerId, fallbackQty, lines, msgId, opId));
          return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, type, null);
        }
        case "BlockBookingEntitlement" -> {
          UUID bookingId = requireUuid(payload, "bookingId");
          UUID perfId = requireUuid(payload, "performanceId");
          UUID customerId = requireUuid(payload, "customerId");
          String cancelType = payload.path("cancellationType").asText("ORDINARY");
          String reason = payload.path("reason").asText(cancelType);
          try {
            blockEntitlementHandler.handle(
                new BlockBookingEntitlementCommand(
                    bookingId, perfId, customerId, cancelType, reason, opId, msgId));
          } catch (TicketingDomainException ex) {
            if ("ORDINARY".equalsIgnoreCase(cancelType)
                && ("CANCELLATION_DEADLINE_PASSED".equals(ex.errorCode())
                    || "TICKET_ALREADY_USED".equals(ex.errorCode()))) {
              // AUD-16: Ordinary paid cancellation rejection is a valid business outcome, NOT a
              // poison message! Record inbox atomically and notify booking-service so the booking
              // transitions CANCELLATION_PENDING -> CONFIRMED without stalling the SQS FIFO group.
              final UUID finalMsgId = msgId;
              Instant now = clock.instant();
              transactions.execute(
                  () -> {
                    boolean fresh =
                        ticketingRepository.recordInboxOnce(
                            finalMsgId, "booking-service", opId, "BlockBookingEntitlement", now);
                    if (!fresh) {
                      return null;
                    }
                    String safeReason = ex.errorCode().replace("\\", "\\\\").replace("\"", "\\\"");
                    String rejectPayload =
                        "{\"bookingId\":\""
                            + bookingId
                            + "\",\"performanceId\":\""
                            + perfId
                            + "\",\"customerId\":\""
                            + customerId
                            + "\",\"resultType\":\"CANCELLATION_REJECTED\",\"reason\":\""
                            + safeReason
                            + "\",\"occurredAt\":\""
                            + now
                            + "\"}";
                    ticketingRepository.enqueueOutbox(
                        UuidTicketingIdGenerator.nextUuidV7(),
                        "BookingEntitlement",
                        bookingId,
                        0L,
                        "BookingCancellationRejected",
                        "SQS",
                        "booking.commands.fifo",
                        "booking:" + bookingId,
                        opId,
                        rejectPayload,
                        now);
                    ticketingRepository.enqueueOutbox(
                        UuidTicketingIdGenerator.nextUuidV7(),
                        "BookingEntitlement",
                        bookingId,
                        0L,
                        "BookingCancellationRejected",
                        "KAFKA",
                        "ticketing.entitlement.events.v1",
                        bookingId.toString(),
                        opId,
                        rejectPayload,
                        now);
                    return null;
                  });
              return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, type, null);
            }
            throw ex;
          }
          return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, type, null);
        }
        case "UpdatePerformanceGateWindow" -> {
          UUID perfId = requireUuid(payload, "performanceId");
          Instant opensAt = requireInstant(payload, "checkInOpensAt");
          Instant closesAt = requireInstant(payload, "checkInClosesAt");
          boolean cancelEnabled = payload.path("cancellationEnabled").asBoolean(true);
          Instant cancelDeadline =
              payload.hasNonNull("cancellationDeadline")
                      && !payload.get("cancellationDeadline").asText().isBlank()
                  ? Instant.parse(payload.get("cancellationDeadline").asText())
                  : null;
          registerGateHandler.handle(
              new RegisterPerformanceGateCommand(
                  perfId, opensAt, closesAt, cancelEnabled, cancelDeadline, msgId, opId));
          sendCatalogReply("RescheduleBarrierAck", perfId, opId, "resched-ack-tkt-");
          return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, type, null);
        }
        case "ClosePerformanceCheckInGate", "PerformanceCancellationBarrier" -> {
          UUID perfId = requireUuid(payload, "performanceId");
          String reason = payload.path("reason").asText("ORGANIZER_CANCELLED");
          closeGateHandler.handle(new ClosePerformanceGateCommand(perfId, msgId, opId, reason));
          sendCatalogReply("CancellationBarrierAck", perfId, opId, "cancel-ack-tkt-");
          return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, type, null);
        }
        default -> {
          LOGGER.error(
              "Unrecognized ticketing commandType={} (failing closed -> quarantining group)", type);
          return new InboundOutcome(
              InboundDisposition.PERMANENT_POISON,
              msgId,
              type.isBlank() ? "MISSING_COMMAND_TYPE" : type,
              "UNRECOGNIZED_COMMAND_TYPE:" + type);
        }
      }
    } catch (JsonProcessingException | IllegalArgumentException | TicketingDomainException ex) {
      LOGGER.error(
          "Permanent ticketing command failure type={} messageId={}: {}",
          type,
          msg.messageId(),
          ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.PERMANENT_POISON, msgId, type, truncate(ex.getMessage(), 512));
    } catch (RuntimeException ex) {
      LOGGER.warn(
          "Transient ticketing command failure type={} messageId={} (will retry): {}",
          type,
          msg.messageId(),
          ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.TRANSIENT_FAILURE, msgId, type, truncate(ex.getMessage(), 512));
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
    UUID deadLetterId = UuidTicketingIdGenerator.nextUuidV7();
    String reason = outcome.reason() != null ? outcome.reason() : "POISON_COMMAND";
    transactions.execute(
        () -> {
          groupBarrierRepository.quarantineGroup(
              groupId, outcome.messageId(), outcome.commandType(), reason, now);
          deadLetterRepository.saveAndFlush(
              new TicketingInboxDeadLetterJpaEntity(
                  deadLetterId,
                  outcome.messageId(),
                  groupId,
                  outcome.commandType(),
                  payloadJson,
                  reason,
                  now));
          return null;
        });
    forwardToDlqBestEffort(queueName, groupId, outcome.messageId(), payloadJson);
  }

  private void stageDependentDeadLetter(String queueName, String groupId, Message msg) {
    Instant now = clock.instant();
    String commandType = "DEPENDENT_ON_QUARANTINED_GROUP";
    UUID msgId =
        UUID.nameUUIDFromBytes(
            (msg.messageId() != null ? msg.messageId() : msg.body())
                .getBytes(StandardCharsets.UTF_8));
    try {
      JsonNode root = objectMapper.readTree(msg.body());
      commandType =
          root.path("commandType")
              .asText(root.path("eventType").asText("DEPENDENT_ON_QUARANTINED_GROUP"));
      msgId =
          deterministicMessageId(
              msg.messageId(),
              root.path("eventId").asText(""),
              commandType,
              root.path("operationId").asText(""),
              msg.body());
    } catch (JsonProcessingException ex) {
      LOGGER.debug(
          "Could not parse dependent dead-letter payload for group={}: {}",
          groupId,
          ex.getMessage());
    }
    final UUID finalMsgId = msgId;
    final String finalCommandType = commandType;
    UUID deadLetterId = UuidTicketingIdGenerator.nextUuidV7();
    transactions.execute(
        () -> {
          deadLetterRepository.saveAndFlush(
              new TicketingInboxDeadLetterJpaEntity(
                  deadLetterId,
                  finalMsgId,
                  groupId,
                  finalCommandType,
                  msg.body(),
                  "PREREQUISITE_GROUP_QUARANTINED",
                  now));
          return null;
        });
    forwardToDlqBestEffort(queueName, groupId, finalMsgId, msg.body());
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

  private void sendCatalogReply(String replyType, UUID perfId, UUID opId, String dedupPrefix)
      throws JsonProcessingException {
    Map<String, Object> ack = new LinkedHashMap<>();
    ack.put("replyType", replyType);
    ack.put("aggregateId", perfId.toString());
    ack.put("participant", "TICKETING");
    ack.put("operationId", opId.toString());
    ack.put("sealedReservationCount", 0);
    sqsClient.sendMessage(
        SendMessageRequest.builder()
            .queueUrl(queueUrl(catalogRepliesQueueName))
            .messageGroupId(perfId.toString())
            .messageDeduplicationId(dedupPrefix + perfId + "-" + opId)
            .messageBody(objectMapper.writeValueAsString(ack))
            .build());
  }

  private static List<IssueTicketsCommand.TicketLine> parseLines(JsonNode payload) {
    JsonNode linesNode = payload.get("lines");
    if (linesNode == null || !linesNode.isArray() || linesNode.isEmpty()) {
      return List.of();
    }
    List<IssueTicketsCommand.TicketLine> result = new ArrayList<>(linesNode.size());
    int idx = 0;
    for (JsonNode item : linesNode) {
      int lineIndex = item.hasNonNull("lineIndex") ? item.get("lineIndex").asInt() : idx;
      UUID categoryId = requireUuid(item, "categoryId");
      int qty = item.path("quantity").asInt(0);
      if (qty <= 0) {
        throw new IllegalArgumentException("Line quantity must be > 0");
      }
      result.add(new IssueTicketsCommand.TicketLine(lineIndex, categoryId, qty));
      idx++;
    }
    return List.copyOf(result);
  }

  private OptionalLong tryAcquireOrRenewLease(String leaseName) {
    Instant now = clock.instant();
    return transactions.execute(
        () -> {
          Optional<TicketingSchedulerLeaseJpaEntity> existing =
              leaseRepository.findByLeaseNameForUpdate(leaseName);
          if (existing.isEmpty()) {
            leaseRepository.saveAndFlush(
                new TicketingSchedulerLeaseJpaEntity(
                    leaseName, instanceId, now.plusSeconds(LEASE_SECONDS), now, 1L));
            return OptionalLong.of(1L);
          }
          TicketingSchedulerLeaseJpaEntity lease = existing.get();
          if (instanceId.equals(lease.getOwnerId()) || !lease.getExpiresAt().isAfter(now)) {
            long fence = lease.renew(instanceId, now.plusSeconds(LEASE_SECONDS), now);
            leaseRepository.saveAndFlush(lease);
            return OptionalLong.of(fence);
          }
          return OptionalLong.empty();
        });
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

  private static UUID deterministicMessageId(
      String sqsMessageId, String rawEventId, String type, String rawOpId, String body) {
    if (rawEventId != null && !rawEventId.isBlank()) {
      try {
        return UUID.fromString(rawEventId);
      } catch (IllegalArgumentException ignored) {
        LOGGER.debug("Non-UUID eventId={}, deriving deterministic UUID", rawEventId);
      }
    }
    String seed =
        (rawOpId != null && !rawOpId.isBlank())
            ? type + ":" + rawOpId
            : (sqsMessageId != null && !sqsMessageId.isBlank())
                ? "sqs:" + sqsMessageId
                : type + ":" + body.hashCode();
    return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
  }

  private static UUID parseOrDeriveUuid(String raw, UUID fallback) {
    if (raw == null || raw.isBlank()) {
      return fallback;
    }
    try {
      return UUID.fromString(raw);
    } catch (IllegalArgumentException ex) {
      return UUID.nameUUIDFromBytes(raw.getBytes(StandardCharsets.UTF_8));
    }
  }

  private static UUID requireUuid(JsonNode payload, String field) {
    String raw = payload.path(field).asText("");
    if (raw.isBlank()) {
      throw new IllegalArgumentException("Missing required UUID field: " + field);
    }
    return UUID.fromString(raw);
  }

  private static Instant requireInstant(JsonNode payload, String field) {
    String raw = payload.path(field).asText("");
    if (raw.isBlank()) {
      throw new IllegalArgumentException("Missing required timestamp field: " + field);
    }
    return Instant.parse(raw);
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

  private void runGuarded(String taskName, Runnable task) {
    try {
      task.run();
    } catch (Throwable ex) {
      LOGGER.error(
          "Uncaught error in ticketing runtime worker [{}]: {}", taskName, ex.getMessage());
    }
  }
}
