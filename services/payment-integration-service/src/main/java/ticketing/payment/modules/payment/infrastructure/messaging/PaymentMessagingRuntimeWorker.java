package ticketing.payment.modules.payment.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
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
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentAttemptJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentInboxJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentOutboxJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentSchedulerLeaseJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentSessionJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.RefundOperationJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentAttemptRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentOutboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentSchedulerLeaseRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentSessionRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataRefundOperationRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.UuidPaymentIdGenerator;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

/**
 * Production Payment Integration runtime worker: SKIP LOCKED transactional outbox relay (SQS FIFO +
 * awaited Kafka with optional Debezium CDC mode), idempotent {@code payment-commands.fifo} consumer
 * with non-deletion on transient failures, and DB-leased reconciler covering all stale unresolved
 * attempts (REGISTERED/DISPATCHING/PENDING/UNKNOWN) and non-terminal refunds (REQUESTED/PENDING).
 */
public final class PaymentMessagingRuntimeWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(PaymentMessagingRuntimeWorker.class);
  private static final List<String> UNRESOLVED_ATTEMPT_STATUSES =
      List.of("REGISTERED", "DISPATCHING", "PENDING", "UNKNOWN");
  private static final List<String> PENDING_REFUND_STATUSES = List.of("REQUESTED", "PENDING");
  private static final long RECONCILE_AGE_SECONDS = 30L;
  private static final long LEASE_SECONDS = 25L;

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final SpringDataPaymentOutboxRepository outboxRepository;
  private final SpringDataPaymentInboxRepository inboxRepository;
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
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(3);

  public PaymentMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      SpringDataPaymentOutboxRepository outboxRepository,
      SpringDataPaymentInboxRepository inboxRepository,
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
    this.inboxRepository = Objects.requireNonNull(inboxRepository, "inboxRepository required");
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
    LOGGER.info(
        "PaymentMessagingRuntimeWorker started (outbox kafkaRelay={} + {} + reconciler)",
        kafkaRelayEnabled,
        commandsQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  public void relayOutbox() {
    Instant now = clock.instant();
    transactions.execute(
        () -> {
          List<PaymentOutboxJpaEntity> batch =
              kafkaRelayEnabled
                  ? outboxRepository.findClaimableBatch(now, 25)
                  : outboxRepository.findClaimableSqsBatch(now, 25);
          for (PaymentOutboxJpaEntity row : batch) {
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
                kafkaTemplate
                    .send(eventsTopic, row.getPartitionOrGroupKey(), body)
                    .get(5, TimeUnit.SECONDS);
              }
              row.markPublished(clock.instant());
              outboxRepository.save(row);
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
              row.markRetryOrFailed(clock.instant());
              outboxRepository.save(row);
              return null;
            } catch (JsonProcessingException
                | ExecutionException
                | TimeoutException
                | RuntimeException ex) {
              LOGGER.warn(
                  "Payment outbox relay error id={} attempt={}: {}",
                  row.getId(),
                  row.getAttemptCount() + 1,
                  ex.getMessage());
              row.markRetryOrFailed(clock.instant());
              outboxRepository.save(row);
            }
          }
          return null;
        });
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
        if (handleCommand(msg)) {
          sqsClient.deleteMessage(
              DeleteMessageRequest.builder()
                  .queueUrl(qUrl)
                  .receiptHandle(msg.receiptHandle())
                  .build());
        }
      }
    } catch (SdkException ex) {
      LOGGER.warn("Payment commands poll error: {}", ex.getMessage());
    }
  }

  public void reconcileUnresolved() {
    if (!tryAcquireLease("payment-reconciler")) {
      return;
    }
    Instant cutoff = clock.instant().minusSeconds(RECONCILE_AGE_SECONDS);
    reconcileUnresolvedAttempts(cutoff);
    reconcilePendingRefunds(cutoff);
  }

  private void reconcileUnresolvedAttempts(Instant cutoff) {
    List<PaymentAttemptJpaEntity> unresolved =
        transactions.execute(
            () ->
                attemptRepository.findTop50ByStatusInAndUpdatedAtBeforeOrderByUpdatedAtAsc(
                    UNRESOLVED_ATTEMPT_STATUSES, cutoff));
    for (PaymentAttemptJpaEntity att : unresolved) {
      PaymentSessionJpaEntity sess =
          transactions.execute(
              () -> sessionRepository.findById(att.getPaymentSessionId()).orElse(null));
      if (sess == null) {
        continue;
      }
      boolean gateClosed =
          "CLOSED".equals(sess.getInitiationGateStatus())
              || (sess.getCheckoutDeadline() != null
                  && !clock.instant().isBefore(sess.getCheckoutDeadline()));
      try {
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

  private void reconcilePendingRefunds(Instant cutoff) {
    List<RefundOperationJpaEntity> pendingRefunds =
        transactions.execute(
            () ->
                refundRepository.findTop50ByStatusInAndUpdatedAtBeforeOrderByUpdatedAtAsc(
                    PENDING_REFUND_STATUSES, cutoff));
    for (RefundOperationJpaEntity ref : pendingRefunds) {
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

  private boolean handleCommand(Message msg) {
    try {
      JsonNode root = objectMapper.readTree(msg.body());
      String type = root.path("commandType").asText(root.path("eventType").asText(""));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      String rawOpId = root.path("operationId").asText("");
      UUID messageId = deterministicMessageId(msg.messageId(), type, rawOpId, msg.body());
      UUID opUuid = parseOrDeriveUuid(rawOpId, messageId);
      if (isAlreadyProcessed(messageId)) {
        return true;
      }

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
          prepareSessionHandler.handle(
              new PrepareSessionCommand(
                  bookingId, perfId, customerId, amount, currency, checkoutDeadline));
          recordInboxProcessed(messageId, "booking-service", opUuid, type);
          return true;
        }
        case "ClosePaymentInitiation" -> {
          UUID bookingId = requireUuid(payload, "bookingId");
          String reason = payload.path("reason").asText("HOLD_EXPIRED_OR_WITHDRAWN");
          CloseInitiationGateResult res =
              closeGateHandler.handle(new CloseInitiationGateCommand(bookingId, reason));
          if (res.safeForUnpaidRelease()) {
            safeReleaseHandler.handle(new AuthorizeSafeReleaseCommand(bookingId, reason));
          }
          recordInboxProcessed(messageId, "booking-service", opUuid, type);
          return true;
        }
        case "AuthorizeSafeRelease" -> {
          UUID bookingId = requireUuid(payload, "bookingId");
          String reason = payload.path("reason").asText("SAFE_UNPAID_RELEASE");
          safeReleaseHandler.handle(new AuthorizeSafeReleaseCommand(bookingId, reason));
          recordInboxProcessed(messageId, "booking-service", opUuid, type);
          return true;
        }
        case "RequestFullRefund" -> {
          UUID bookingId = requireUuid(payload, "bookingId");
          long amount = requireAmount(payload);
          String currency = requireNonBlank(payload, "currency");
          String reason = payload.path("reason").asText("BOOKING_CANCELLED_REFUND");
          requestRefundHandler.handle(
              new RequestRefundCommand(bookingId, amount, currency, "refund-" + bookingId, reason));
          recordInboxProcessed(messageId, "booking-service", opUuid, type);
          return true;
        }
        case "ClosePerformancePaymentGate", "PerformanceCancellationBarrier" -> {
          UUID perfId = requireUuid(payload, "performanceId");
          String reason = payload.path("reason").asText("ORGANIZER_CANCELLED_PERFORMANCE");
          Instant now = clock.instant();
          transactions.execute(
              () -> {
                paymentSessionRepository.closePerformanceGate(perfId, now);
                return null;
              });
          List<PaymentSessionJpaEntity> sessions =
              transactions.execute(() -> sessionRepository.findByPerformanceId(perfId));
          // Never swallow per-booking closure errors: fail the barrier message so SQS retries!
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
          recordInboxProcessed(messageId, "event-catalog-service", opUuid, type);
          return true;
        }
        default -> {
          LOGGER.debug("Ignoring unrecognized payment commandType={}", type);
          return true;
        }
      }
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.error(
          "Permanent malformed payment command messageId={}: {}", msg.messageId(), ex.getMessage());
      return false;
    } catch (RuntimeException ex) {
      LOGGER.warn(
          "Transient payment command failure messageId={} (will retry via SQS): {}",
          msg.messageId(),
          ex.getMessage());
      return false;
    }
  }

  private boolean tryAcquireLease(String leaseName) {
    Instant now = clock.instant();
    return Boolean.TRUE.equals(
        transactions.execute(
            () -> {
              Optional<PaymentSchedulerLeaseJpaEntity> existing =
                  leaseRepository.findByLeaseNameForUpdate(leaseName);
              if (existing.isEmpty()) {
                leaseRepository.saveAndFlush(
                    new PaymentSchedulerLeaseJpaEntity(
                        leaseName, instanceId, now.plusSeconds(LEASE_SECONDS), now));
                return true;
              }
              PaymentSchedulerLeaseJpaEntity lease = existing.get();
              if (instanceId.equals(lease.getOwnerId()) || !lease.getExpiresAt().isAfter(now)) {
                lease.renew(instanceId, now.plusSeconds(LEASE_SECONDS), now);
                leaseRepository.saveAndFlush(lease);
                return true;
              }
              return false;
            }));
  }

  private boolean isAlreadyProcessed(UUID messageId) {
    return Boolean.TRUE.equals(transactions.execute(() -> inboxRepository.existsById(messageId)));
  }

  private void recordInboxProcessed(
      UUID messageId, String producer, UUID operationId, String messageType) {
    transactions.execute(
        () -> {
          if (!inboxRepository.existsById(messageId)) {
            inboxRepository.saveAndFlush(
                new PaymentInboxJpaEntity(
                    messageId, producer, operationId, messageType, clock.instant()));
          }
          return null;
        });
  }

  private static UUID deterministicMessageId(
      String sqsMessageId, String type, String rawOpId, String body) {
    String seed =
        (sqsMessageId != null && !sqsMessageId.isBlank())
            ? "sqs:" + sqsMessageId
            : type + ":" + rawOpId + ":" + body.hashCode();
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
        payload.hasNonNull("amountMinorUnits")
            ? payload.get("amountMinorUnits").asLong(0L)
            : payload.path("amountMinor").asLong(0L);
    if (amount <= 0L) {
      throw new IllegalArgumentException("Missing or non-positive payment amount");
    }
    return amount;
  }

  private static String requireNonBlank(JsonNode payload, String field) {
    String val = payload.path(field).asText("").trim();
    if (val.isBlank()) {
      throw new IllegalArgumentException("Missing required field: " + field);
    }
    return val;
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
