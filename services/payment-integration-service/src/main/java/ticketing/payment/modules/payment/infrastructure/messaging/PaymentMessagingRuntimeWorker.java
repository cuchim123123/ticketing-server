package ticketing.payment.modules.payment.infrastructure.messaging;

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
import ticketing.payment.modules.payment.application.commands.authorizesaferelease.AuthorizeSafeReleaseCommand;
import ticketing.payment.modules.payment.application.commands.authorizesaferelease.AuthorizeSafeReleaseHandler;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateCommand;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateHandler;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateResult;
import ticketing.payment.modules.payment.application.commands.preparesession.PrepareSessionCommand;
import ticketing.payment.modules.payment.application.commands.preparesession.PrepareSessionHandler;
import ticketing.payment.modules.payment.application.commands.reconcileattempt.ReconcileAttemptCommand;
import ticketing.payment.modules.payment.application.commands.reconcileattempt.ReconcileAttemptHandler;
import ticketing.payment.modules.payment.application.commands.requestrefund.RequestRefundCommand;
import ticketing.payment.modules.payment.application.commands.requestrefund.RequestRefundHandler;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentAttemptJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentInboxDeadLetterJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentKafkaOutboxCursorJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentKafkaOutboxJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentOutboxGroupCursorJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentOutboxJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentSchedulerLeaseJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentSessionJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.RefundOperationJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentAttemptRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxDeadLetterRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxGroupBarrierRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxRetryStateRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentKafkaOutboxCursorRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentKafkaOutboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentOutboxGroupCursorRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentOutboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentSchedulerLeaseRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentSessionRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataRefundOperationRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.UuidPaymentIdGenerator;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

/**
 * Production Payment Integration runtime worker (AUD-01, AUD-02, AUD-03, AUD-04, AUD-05, AUD-06):
 *
 * <ul>
 *   <li>3-phase per-group cursor outbox relay (SQS FIFO + optional Kafka relay when Debezium CDC is
 *       disabled) without holding DB locks across broker I/O.
 *   <li>SQS FIFO batch consumer requesting {@code MESSAGE_GROUP_ID}, short-circuiting same-group
 *       tail messages with visibility reset, quarantining poison prerequisites via {@code
 *       inbox_group_barriers}, failing closed on unknown commands, and keying atomic inbox records
 *       on producer {@code eventId} (never SQS {@code messageId}) inside handler transactions.
 *   <li>Fenced DB-leased reconciler with strict wall-clock deadline bounding (`leaseUntil - 5s`) so
 *       slow provider calls never overrun lease TTL across replicas.
 * </ul>
 */
public final class PaymentMessagingRuntimeWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(PaymentMessagingRuntimeWorker.class);
  private static final List<String> UNRESOLVED_ATTEMPT_STATUSES =
      List.of("REGISTERED", "DISPATCHING", "PENDING", "UNKNOWN");
  private static final List<String> PENDING_REFUND_STATUSES = List.of("REQUESTED", "PENDING");
  private static final long RECONCILE_AGE_SECONDS = 30L;
  private static final long LEASE_SECONDS = 25L;
  private static final Duration OUTBOX_GROUP_LEASE = Duration.ofSeconds(20);
  private static final Duration KAFKA_RETENTION = Duration.ofDays(7);
  private static final int MAX_GROUPS_PER_POLL = 16;
  private static final int MAX_ROWS_PER_GROUP = 25;
  private static final int MAX_OUTBOX_ATTEMPTS = 20;
  private static final int MAX_INBOX_TRANSIENT_ATTEMPTS = 15;
  private static final String LEASE_RECONCILER = "payment-reconciler";
  private static final String LEASE_KAFKA_PRUNE = "payment-kafka-outbox-prune";

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final SpringDataPaymentOutboxRepository outboxRepository;
  private final SpringDataPaymentOutboxGroupCursorRepository sqsCursorRepository;
  private final SpringDataPaymentKafkaOutboxRepository kafkaOutboxRepository;
  private final SpringDataPaymentKafkaOutboxCursorRepository kafkaCursorRepository;
  private final SpringDataPaymentInboxRepository inboxRepository;
  private final SpringDataPaymentInboxGroupBarrierRepository groupBarrierRepository;
  private final SpringDataPaymentInboxRetryStateRepository retryStateRepository;
  private final SpringDataPaymentInboxDeadLetterRepository deadLetterRepository;
  private final SpringDataPaymentSessionRepository sessionRepository;
  private final SpringDataPaymentAttemptRepository attemptRepository;
  private final SpringDataRefundOperationRepository refundRepository;
  private final SpringDataPaymentSchedulerLeaseRepository leaseRepository;
  private final PaymentSessionRepository paymentSessionRepository;
  private final TransactionRunner transactions;
  private final PrepareSessionHandler prepareSessionHandler;
  private final CloseInitiationGateHandler closeGateHandler;
  private final AuthorizeSafeReleaseHandler safeReleaseHandler;
  private final RequestRefundHandler requestRefundHandler;
  private final ReconcileAttemptHandler reconcileAttemptHandler;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String commandsQueueName;
  private final String catalogRepliesQueueName;
  private final String eventsTopic;
  private final String instanceId = "payment-" + UuidPaymentIdGenerator.nextUuidV7();
  private final Map<String, String> queueUrlCache = new ConcurrentHashMap<>();
  private final ScheduledExecutorService executor = new ScheduledThreadPoolExecutor(4);

  private record ClaimedSqsGroup(
      String groupKey,
      long lastPublishedSeq,
      long fenceToken,
      int attemptCount,
      List<PaymentOutboxJpaEntity> rows) {}

  private record ClaimedKafkaGroup(
      String groupKey,
      long lastPublishedSeq,
      long fenceToken,
      int attemptCount,
      List<PaymentKafkaOutboxJpaEntity> rows) {}

  private enum InboundDisposition {
    SUCCEEDED,
    TRANSIENT_FAILURE,
    PERMANENT_POISON
  }

  private record InboundOutcome(
      InboundDisposition disposition, UUID messageId, String commandType, String reason) {}

  public PaymentMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      SpringDataPaymentOutboxRepository outboxRepository,
      SpringDataPaymentOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataPaymentKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataPaymentKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataPaymentInboxRepository inboxRepository,
      SpringDataPaymentInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataPaymentInboxRetryStateRepository retryStateRepository,
      SpringDataPaymentInboxDeadLetterRepository deadLetterRepository,
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      SpringDataRefundOperationRepository refundRepository,
      SpringDataPaymentSchedulerLeaseRepository leaseRepository,
      PaymentSessionRepository paymentSessionRepository,
      TransactionRunner transactions,
      PrepareSessionHandler prepareSessionHandler,
      CloseInitiationGateHandler closeGateHandler,
      AuthorizeSafeReleaseHandler safeReleaseHandler,
      RequestRefundHandler requestRefundHandler,
      ReconcileAttemptHandler reconcileAttemptHandler,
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
    this.inboxRepository = Objects.requireNonNull(inboxRepository, "inboxRepository required");
    this.groupBarrierRepository =
        Objects.requireNonNull(groupBarrierRepository, "groupBarrierRepository required");
    this.retryStateRepository =
        Objects.requireNonNull(retryStateRepository, "retryStateRepository required");
    this.deadLetterRepository =
        Objects.requireNonNull(deadLetterRepository, "deadLetterRepository required");
    this.sessionRepository =
        Objects.requireNonNull(sessionRepository, "sessionRepository required");
    this.attemptRepository =
        Objects.requireNonNull(attemptRepository, "attemptRepository required");
    this.refundRepository = Objects.requireNonNull(refundRepository, "refundRepository required");
    this.leaseRepository = Objects.requireNonNull(leaseRepository, "leaseRepository required");
    this.paymentSessionRepository =
        Objects.requireNonNull(paymentSessionRepository, "paymentSessionRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.prepareSessionHandler =
        Objects.requireNonNull(prepareSessionHandler, "prepareSessionHandler required");
    this.closeGateHandler = Objects.requireNonNull(closeGateHandler, "closeGateHandler required");
    this.safeReleaseHandler =
        Objects.requireNonNull(safeReleaseHandler, "safeReleaseHandler required");
    this.requestRefundHandler =
        Objects.requireNonNull(requestRefundHandler, "requestRefundHandler required");
    this.reconcileAttemptHandler =
        Objects.requireNonNull(reconcileAttemptHandler, "reconcileAttemptHandler required");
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
        () -> runGuarded("reconciler", this::reconcileUnresolved),
        5000,
        5000,
        TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        () -> runGuarded("kafka-prune", this::pruneKafkaOutbox),
        60_000,
        300_000,
        TimeUnit.MILLISECONDS);
    LOGGER.info(
        "PaymentMessagingRuntimeWorker started holder={} (3-phase outbox kafkaRelay={} + {} + reconciler)",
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
              List<PaymentOutboxGroupCursorJpaEntity> cursors =
                  sqsCursorRepository.claimReadyGroups(
                      instanceId, claimNow, claimNow.plus(OUTBOX_GROUP_LEASE), MAX_GROUPS_PER_POLL);
              List<ClaimedSqsGroup> groups = new ArrayList<>(cursors.size());
              for (PaymentOutboxGroupCursorJpaEntity cursor : cursors) {
                List<PaymentOutboxJpaEntity> rows =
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
      for (PaymentOutboxJpaEntity row : group.rows()) {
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
              "Payment SQS outbox relay error group={} id={} seq={}: {}",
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
              List<PaymentKafkaOutboxCursorJpaEntity> cursors =
                  kafkaCursorRepository.claimReadyGroups(
                      instanceId, claimNow, claimNow.plus(OUTBOX_GROUP_LEASE), MAX_GROUPS_PER_POLL);
              List<ClaimedKafkaGroup> groups = new ArrayList<>(cursors.size());
              for (PaymentKafkaOutboxCursorJpaEntity cursor : cursors) {
                List<PaymentKafkaOutboxJpaEntity> rows =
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
      for (PaymentKafkaOutboxJpaEntity row : group.rows()) {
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
              "Payment Kafka outbox relay error group={} id={} seq={}: {}",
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
      LOGGER.warn("Payment commands poll error: {}", ex.getMessage());
    }
  }

  public void reconcileUnresolved() {
    Instant acquiredAt = clock.instant();
    if (tryAcquireOrRenewLease(LEASE_RECONCILER).isEmpty()) {
      return;
    }
    // AUD-06: Bound work strictly inside lease slice (leaseUntil - 5s) so slow provider HTTP
    // calls never overrun the lease TTL and cause concurrent double-sweeps across replicas.
    Instant leaseDeadline = acquiredAt.plusSeconds(LEASE_SECONDS - 5L);
    Instant cutoff = acquiredAt.minusSeconds(RECONCILE_AGE_SECONDS);
    reconcileUnresolvedAttempts(cutoff, leaseDeadline);
    if (clock.instant().isBefore(leaseDeadline)) {
      reconcileExpiredOpenSessions(acquiredAt, leaseDeadline);
    }
    if (clock.instant().isBefore(leaseDeadline)) {
      reconcilePendingRefunds(cutoff, leaseDeadline);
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
      LOGGER.info("Pruned {} expired payment kafka_outbox_events rows", deleted);
    }
  }

  private void reconcileUnresolvedAttempts(Instant cutoff, Instant leaseDeadline) {
    List<PaymentAttemptJpaEntity> unresolved =
        transactions.execute(
            () ->
                attemptRepository.findTop50ByStatusInAndUpdatedAtBeforeOrderByUpdatedAtAsc(
                    UNRESOLVED_ATTEMPT_STATUSES, cutoff));
    for (PaymentAttemptJpaEntity att : unresolved) {
      if (!clock.instant().isBefore(leaseDeadline)) {
        LOGGER.debug("Stopping payment attempt reconciliation at lease deadline");
        return;
      }
      PaymentSessionJpaEntity sess =
          transactions.execute(
              () -> sessionRepository.findById(att.getPaymentSessionId()).orElse(null));
      if (sess == null) {
        continue;
      }
      boolean deadlineExpired =
          sess.getCheckoutDeadline() != null
              && !clock.instant().isBefore(sess.getCheckoutDeadline());
      boolean gateClosed = "CLOSED".equals(sess.getInitiationGateStatus()) || deadlineExpired;
      try {
        // AUD-17: Auto-close expired session initiation gate so AuthorizeSafeRelease never
        // deadlocks waiting for a delayed ClosePaymentInitiation command.
        if (deadlineExpired && !"CLOSED".equals(sess.getInitiationGateStatus())) {
          closeGateHandler.handle(
              new CloseInitiationGateCommand(sess.getBookingId(), "CHECKOUT_DEADLINE_EXPIRED"));
        }
        reconcileAttemptHandler.handle(
            new ReconcileAttemptCommand(sess.getBookingId(), att.getId(), gateClosed));
        if (gateClosed) {
          safeReleaseHandler.handle(
              new AuthorizeSafeReleaseCommand(sess.getBookingId(), "RECONCILED_NON_COLLECTIBLE"));
        }
      } catch (RuntimeException ex) {
        LOGGER.debug(
            "Reconciliation attempt deferred booking={} attempt={}: {}",
            sess.getBookingId(),
            att.getId(),
            ex.getMessage());
      }
    }
  }

  private void reconcileExpiredOpenSessions(Instant now, Instant leaseDeadline) {
    List<PaymentSessionJpaEntity> expiredOpen =
        transactions.execute(
            () ->
                sessionRepository
                    .findTop50ByInitiationGateStatusAndCollectionStatusNotAndCheckoutDeadlineBeforeOrderByCheckoutDeadlineAsc(
                        "OPEN", "COLLECTED", now));
    for (PaymentSessionJpaEntity sess : expiredOpen) {
      if (!clock.instant().isBefore(leaseDeadline)) {
        return;
      }
      try {
        CloseInitiationGateResult res =
            closeGateHandler.handle(
                new CloseInitiationGateCommand(sess.getBookingId(), "CHECKOUT_DEADLINE_EXPIRED"));
        if (res.safeForUnpaidRelease()) {
          safeReleaseHandler.handle(
              new AuthorizeSafeReleaseCommand(sess.getBookingId(), "CHECKOUT_DEADLINE_EXPIRED"));
        }
      } catch (RuntimeException ex) {
        LOGGER.debug(
            "Expired session gate-close deferred booking={}: {}",
            sess.getBookingId(),
            ex.getMessage());
      }
    }
  }

  private void reconcilePendingRefunds(Instant cutoff, Instant leaseDeadline) {
    List<RefundOperationJpaEntity> pendingRefunds =
        transactions.execute(
            () ->
                refundRepository.findTop50ByStatusInAndUpdatedAtBeforeOrderByUpdatedAtAsc(
                    PENDING_REFUND_STATUSES, cutoff));
    for (RefundOperationJpaEntity ref : pendingRefunds) {
      if (!clock.instant().isBefore(leaseDeadline)) {
        LOGGER.debug("Stopping payment refund reconciliation at lease deadline");
        return;
      }
      try {
        requestRefundHandler.reconcilePendingRefund(ref.getBookingId(), ref.getId());
      } catch (RuntimeException ex) {
        LOGGER.debug(
            "Refund reconciliation deferred booking={} refund={}: {}",
            ref.getBookingId(),
            ref.getId(),
            ex.getMessage());
      }
    }
  }

  private InboundOutcome handleCommand(Message msg) {
    UUID messageId =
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
      // AUD-03: Key inbox on stable producer eventId (NEVER volatile SQS messageId first!).
      messageId =
          deterministicProducerMessageId(rawEventId, type, rawOpId, msg.messageId(), msg.body());
      UUID opUuid = parseOrDeriveUuid(rawOpId, messageId);
      final UUID finalMsgId = messageId;
      final String finalType = type;

      switch (type) {
        case "PreparePaymentSession" -> {
          UUID bookingId = requireUuid(payload, "bookingId");
          UUID perfId = requireUuid(payload, "performanceId");
          UUID customerId = requireUuid(payload, "customerId");
          long amount = requireAmount(payload);
          String currency = requireNonBlank(payload, "currency");
          Instant checkoutDeadline =
              payload.hasNonNull("checkoutDeadline")
                      && !payload.get("checkoutDeadline").asText().isBlank()
                  ? Instant.parse(payload.get("checkoutDeadline").asText())
                  : null;
          transactions.execute(
              () -> {
                if (inboxRepository.insertIgnore(
                        finalMsgId, "booking-service", opUuid, finalType, clock.instant())
                    == 0) {
                  return null;
                }
                prepareSessionHandler.handle(
                    new PrepareSessionCommand(
                        bookingId, perfId, customerId, amount, currency, checkoutDeadline));
                return null;
              });
          return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
        }
        case "ClosePaymentInitiation" -> {
          UUID bookingId = requireUuid(payload, "bookingId");
          String reason = payload.path("reason").asText("HOLD_EXPIRED_OR_WITHDRAWN");
          transactions.execute(
              () -> {
                if (inboxRepository.insertIgnore(
                        finalMsgId, "booking-service", opUuid, finalType, clock.instant())
                    == 0) {
                  return null;
                }
                CloseInitiationGateResult res =
                    closeGateHandler.handle(new CloseInitiationGateCommand(bookingId, reason));
                if (res.safeForUnpaidRelease()) {
                  safeReleaseHandler.handle(new AuthorizeSafeReleaseCommand(bookingId, reason));
                }
                return null;
              });
          return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
        }
        case "AuthorizeSafeRelease" -> {
          UUID bookingId = requireUuid(payload, "bookingId");
          String reason = payload.path("reason").asText("SAFE_UNPAID_RELEASE");
          transactions.execute(
              () -> {
                if (inboxRepository.insertIgnore(
                        finalMsgId, "booking-service", opUuid, finalType, clock.instant())
                    == 0) {
                  return null;
                }
                safeReleaseHandler.handle(new AuthorizeSafeReleaseCommand(bookingId, reason));
                return null;
              });
          return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
        }
        case "RequestFullRefund" -> {
          UUID bookingId = requireUuid(payload, "bookingId");
          long amount = requireAmount(payload);
          String currency = requireNonBlank(payload, "currency");
          String reason = payload.path("reason").asText("BOOKING_CANCELLED_REFUND");
          if (Boolean.TRUE.equals(
              transactions.execute(() -> inboxRepository.existsById(finalMsgId)))) {
            return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
          }
          requestRefundHandler.handle(
              new RequestRefundCommand(bookingId, amount, currency, "refund-" + bookingId, reason));
          transactions.execute(
              () -> {
                inboxRepository.insertIgnore(
                    finalMsgId, "booking-service", opUuid, finalType, clock.instant());
                return null;
              });
          return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
        }
        case "ClosePerformancePaymentGate", "PerformanceCancellationBarrier" -> {
          UUID perfId = requireUuid(payload, "performanceId");
          String reason = payload.path("reason").asText("ORGANIZER_CANCELLED_PERFORMANCE");
          if (Boolean.TRUE.equals(
              transactions.execute(() -> inboxRepository.existsById(finalMsgId)))) {
            return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
          }
          Instant now = clock.instant();
          transactions.execute(
              () -> {
                paymentSessionRepository.closePerformanceGate(perfId, now);
                return null;
              });
          List<PaymentSessionJpaEntity> sessions =
              transactions.execute(() -> sessionRepository.findByPerformanceId(perfId));
          for (PaymentSessionJpaEntity sess : sessions) {
            CloseInitiationGateResult res =
                closeGateHandler.handle(
                    new CloseInitiationGateCommand(sess.getBookingId(), reason));
            if (res.safeForUnpaidRelease()) {
              safeReleaseHandler.handle(
                  new AuthorizeSafeReleaseCommand(sess.getBookingId(), reason));
            }
          }
          Map<String, Object> ack = new LinkedHashMap<>();
          ack.put("replyType", "CancellationBarrierAck");
          ack.put("aggregateId", perfId.toString());
          ack.put("participant", "PAYMENT");
          ack.put("operationId", opUuid.toString());
          ack.put("sealedReservationCount", 0);
          sqsClient.sendMessage(
              SendMessageRequest.builder()
                  .queueUrl(queueUrl(catalogRepliesQueueName))
                  .messageGroupId(perfId.toString())
                  .messageDeduplicationId("cancel-ack-pay-" + perfId + "-" + opUuid)
                  .messageBody(objectMapper.writeValueAsString(ack))
                  .build());
          transactions.execute(
              () -> {
                inboxRepository.insertIgnore(
                    finalMsgId, "event-catalog-service", opUuid, finalType, clock.instant());
                return null;
              });
          return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
        }
        default -> {
          LOGGER.error(
              "Unrecognized payment commandType={} (failing closed -> quarantining group)", type);
          return new InboundOutcome(
              InboundDisposition.PERMANENT_POISON,
              finalMsgId,
              type.isBlank() ? "MISSING_COMMAND_TYPE" : type,
              "UNRECOGNIZED_COMMAND_TYPE:" + type);
        }
      }
    } catch (JsonProcessingException | IllegalArgumentException | PaymentDomainException ex) {
      LOGGER.error(
          "Permanent payment command failure type={} messageId={}: {}",
          type,
          msg.messageId(),
          ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.PERMANENT_POISON, messageId, type, truncate(ex.getMessage(), 512));
    } catch (RuntimeException ex) {
      LOGGER.warn(
          "Transient payment command failure type={} messageId={} (will retry): {}",
          type,
          msg.messageId(),
          ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.TRANSIENT_FAILURE, messageId, type, truncate(ex.getMessage(), 512));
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
    UUID deadLetterId = UuidPaymentIdGenerator.nextUuidV7();
    String reason = outcome.reason() != null ? outcome.reason() : "POISON_COMMAND";
    transactions.execute(
        () -> {
          groupBarrierRepository.quarantineGroup(
              groupId, outcome.messageId(), outcome.commandType(), reason, now);
          deadLetterRepository.saveAndFlush(
              new PaymentInboxDeadLetterJpaEntity(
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
          deterministicProducerMessageId(
              root.path("eventId").asText(""),
              commandType,
              root.path("operationId").asText(""),
              msg.messageId(),
              msg.body());
    } catch (JsonProcessingException ex) {
      LOGGER.debug(
          "Could not parse dependent dead-letter payload for group={}: {}",
          groupId,
          ex.getMessage());
    }
    final UUID finalMsgId = msgId;
    final String finalCommandType = commandType;
    UUID deadLetterId = UuidPaymentIdGenerator.nextUuidV7();
    transactions.execute(
        () -> {
          deadLetterRepository.saveAndFlush(
              new PaymentInboxDeadLetterJpaEntity(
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

  private OptionalLong tryAcquireOrRenewLease(String leaseName) {
    Instant now = clock.instant();
    return transactions.execute(
        () -> {
          Optional<PaymentSchedulerLeaseJpaEntity> existing =
              leaseRepository.findByLeaseNameForUpdate(leaseName);
          if (existing.isEmpty()) {
            leaseRepository.saveAndFlush(
                new PaymentSchedulerLeaseJpaEntity(
                    leaseName, instanceId, now.plusSeconds(LEASE_SECONDS), now, 1L));
            return OptionalLong.of(1L);
          }
          PaymentSchedulerLeaseJpaEntity lease = existing.get();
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

  static UUID deterministicProducerMessageId(
      String rawEventId, String type, String rawOpId, String sqsMessageId, String body) {
    if (rawEventId != null && !rawEventId.isBlank()) {
      try {
        return UUID.fromString(rawEventId);
      } catch (IllegalArgumentException ignored) {
        return UUID.nameUUIDFromBytes(("event:" + rawEventId).getBytes(StandardCharsets.UTF_8));
      }
    }
    if (rawOpId != null && !rawOpId.isBlank()) {
      return UUID.nameUUIDFromBytes((type + ":" + rawOpId).getBytes(StandardCharsets.UTF_8));
    }
    String seed =
        (sqsMessageId != null && !sqsMessageId.isBlank())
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

  private static long requireAmount(JsonNode payload) {
    long amount =
        payload.path("amountMinorUnits").asLong(payload.path("totalAmountMinorUnits").asLong(0L));
    if (amount <= 0L) {
      amount = payload.path("amountMinor").asLong(0L);
    }
    if (amount <= 0L) {
      throw new IllegalArgumentException("Missing required positive amountMinorUnits");
    }
    return amount;
  }

  private static String requireNonBlank(JsonNode payload, String field) {
    String raw = payload.path(field).asText("");
    if (raw.isBlank()) {
      throw new IllegalArgumentException("Missing required field: " + field);
    }
    return raw;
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
      LOGGER.error("Uncaught error in payment runtime worker [{}]: {}", taskName, ex.getMessage());
    }
  }
}
