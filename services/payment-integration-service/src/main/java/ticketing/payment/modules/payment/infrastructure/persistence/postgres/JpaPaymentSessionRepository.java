package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentMetricsPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.entities.PaymentAttempt;
import ticketing.payment.modules.payment.domain.entities.RefundOperation;
import ticketing.payment.modules.payment.domain.valueobjects.AttemptStatus;
import ticketing.payment.modules.payment.domain.valueobjects.CollectionStatus;
import ticketing.payment.modules.payment.domain.valueobjects.InitiationGateStatus;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentAttemptId;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentClosureTombstone;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentMoney;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentSessionId;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.domain.valueobjects.RefundOperationId;
import ticketing.payment.modules.payment.domain.valueobjects.RefundStatus;
import ticketing.payment.modules.payment.domain.valueobjects.ReleaseAuthorization;

public class JpaPaymentSessionRepository implements PaymentSessionRepository {
  private final SpringDataPaymentSessionRepository sessionRepository;
  private final SpringDataPaymentAttemptRepository attemptRepository;
  private final SpringDataClosureTombstoneRepository tombstoneRepository;
  private final SpringDataPerformancePaymentGateRepository performanceGateRepository;
  private final SpringDataWebhookInboxRepository webhookInboxRepository;
  private final SpringDataPaymentQuarantineRepository quarantineRepository;
  private final SpringDataRefundOperationRepository refundRepository;
  private final SpringDataReleaseAuthorizationRepository releaseAuthorizationRepository;
  private final SpringDataPaymentOutboxRepository outboxRepository;
  private final SpringDataPaymentOutboxGroupCursorRepository sqsCursorRepository;
  private final SpringDataPaymentKafkaOutboxRepository kafkaOutboxRepository;
  private final SpringDataPaymentKafkaOutboxCursorRepository kafkaCursorRepository;
  private final PaymentMetricsPort metrics;
  private final Clock clock;

  public JpaPaymentSessionRepository(
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      SpringDataClosureTombstoneRepository tombstoneRepository,
      SpringDataPerformancePaymentGateRepository performanceGateRepository,
      SpringDataWebhookInboxRepository webhookInboxRepository,
      SpringDataPaymentQuarantineRepository quarantineRepository,
      SpringDataRefundOperationRepository refundRepository,
      SpringDataReleaseAuthorizationRepository releaseAuthorizationRepository,
      SpringDataPaymentOutboxRepository outboxRepository,
      SpringDataPaymentOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataPaymentKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataPaymentKafkaOutboxCursorRepository kafkaCursorRepository,
      PaymentMetricsPort metrics,
      Clock clock) {
    this.sessionRepository =
        Objects.requireNonNull(sessionRepository, "sessionRepository required");
    this.attemptRepository =
        Objects.requireNonNull(attemptRepository, "attemptRepository required");
    this.tombstoneRepository =
        Objects.requireNonNull(tombstoneRepository, "tombstoneRepository required");
    this.performanceGateRepository =
        Objects.requireNonNull(performanceGateRepository, "performanceGateRepository required");
    this.webhookInboxRepository =
        Objects.requireNonNull(webhookInboxRepository, "webhookInboxRepository required");
    this.quarantineRepository =
        Objects.requireNonNull(quarantineRepository, "quarantineRepository required");
    this.refundRepository = Objects.requireNonNull(refundRepository, "refundRepository required");
    this.releaseAuthorizationRepository =
        Objects.requireNonNull(
            releaseAuthorizationRepository, "releaseAuthorizationRepository required");
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.sqsCursorRepository =
        Objects.requireNonNull(sqsCursorRepository, "sqsCursorRepository required");
    this.kafkaOutboxRepository =
        Objects.requireNonNull(kafkaOutboxRepository, "kafkaOutboxRepository required");
    this.kafkaCursorRepository =
        Objects.requireNonNull(kafkaCursorRepository, "kafkaCursorRepository required");
    this.metrics = Objects.requireNonNull(metrics, "metrics required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  @Override
  public Optional<PaymentSession> findByBookingId(UUID bookingId) {
    return sessionRepository.findByBookingId(bookingId).map(this::hydrate);
  }

  @Override
  public Optional<PaymentSession> findByBookingIdForUpdate(UUID bookingId) {
    return sessionRepository.findByBookingIdForUpdate(bookingId).map(this::hydrate);
  }

  @Override
  public Optional<PaymentSession> findByAttemptId(PaymentAttemptId attemptId) {
    return attemptRepository
        .findById(attemptId.value())
        .flatMap(a -> sessionRepository.findById(a.getPaymentSessionId()))
        .map(this::hydrate);
  }

  @Override
  public Optional<PaymentSession> findByAttemptIdForUpdate(PaymentAttemptId attemptId) {
    return attemptRepository
        .findById(attemptId.value())
        .flatMap(a -> sessionRepository.findByIdForUpdate(a.getPaymentSessionId()))
        .map(this::hydrate);
  }

  @Override
  public PaymentSession save(PaymentSession session, boolean suppressCollectedOutbox) {
    PaymentSessionJpaEntity existing =
        sessionRepository.findById(session.id().value()).orElse(null);
    boolean newlyCollected =
        session.collectionStatus() == CollectionStatus.COLLECTED
            && (existing == null || !"COLLECTED".equals(existing.getCollectionStatus()));
    PaymentSessionJpaEntity saved;
    if (existing == null) {
      saved =
          sessionRepository.saveAndFlush(
              new PaymentSessionJpaEntity(
                  session.id().value(),
                  session.bookingId(),
                  session.performanceId(),
                  session.customerId(),
                  session.amount().amountMinorUnits(),
                  session.amount().currency(),
                  session.initiationGateStatus().name(),
                  session.collectionStatus().name(),
                  session.activeProviderCode() == null
                      ? null
                      : session.activeProviderCode().value(),
                  session.collectedProviderCode() == null
                      ? null
                      : session.collectedProviderCode().value(),
                  session.checkoutDeadline(),
                  session.version(),
                  session.createdAt(),
                  session.updatedAt()));
    } else {
      if (existing.getVersion() != session.version()) {
        throw new ObjectOptimisticLockingFailureException(
            PaymentSessionJpaEntity.class, session.id().value());
      }
      existing.setInitiationGateStatus(session.initiationGateStatus().name());
      existing.setCollectionStatus(session.collectionStatus().name());
      existing.setActiveProviderCode(
          session.activeProviderCode() == null ? null : session.activeProviderCode().value());
      existing.setCollectedProviderCode(
          session.collectedProviderCode() == null ? null : session.collectedProviderCode().value());
      existing.setUpdatedAt(session.updatedAt());
      saved = sessionRepository.saveAndFlush(existing);
    }

    for (PaymentAttempt attempt : session.attempts()) {
      PaymentAttemptJpaEntity row = attemptRepository.findById(attempt.id().value()).orElse(null);
      if (row == null) {
        attemptRepository.saveAndFlush(
            new PaymentAttemptJpaEntity(
                attempt.id().value(),
                saved.getId(),
                attempt.providerCode().value(),
                attempt.attemptNumber(),
                attempt.idempotencyKey(),
                attempt.providerReference(),
                attempt.status().name(),
                attempt.isDefinitivelyNonCollectible(),
                attempt.failureReason(),
                attempt.version(),
                attempt.createdAt(),
                attempt.updatedAt()));
      } else {
        row.setProviderReference(attempt.providerReference());
        row.setStatus(attempt.status().name());
        row.setDefinitivelyNonCollectible(attempt.isDefinitivelyNonCollectible());
        row.setFailureReason(attempt.failureReason());
        row.setUpdatedAt(attempt.updatedAt());
        attemptRepository.saveAndFlush(row);
      }
    }
    if (newlyCollected && !suppressCollectedOutbox) {
      Instant now = clock.instant();
      String providerCode =
          session.collectedProviderCode() != null ? session.collectedProviderCode().value() : "";
      String payload =
          "{\"eventType\":\"PaymentCollected\",\"bookingId\":\""
              + session.bookingId()
              + "\",\"paymentSessionId\":\""
              + session.id().value()
              + "\",\"performanceId\":\""
              + session.performanceId()
              + "\",\"outcomeType\":\"COLLECTED\",\"providerCode\":\""
              + providerCode
              + "\",\"occurredAt\":\""
              + now
              + "\"}";
      UUID opId = UuidPaymentIdGenerator.nextUuidV7();
      enqueueSqsOutbox(
          "PaymentSession",
          session.id().value(),
          saved.getVersion(),
          "PaymentOutcomeReported",
          "booking.commands.fifo",
          "booking:" + session.bookingId(),
          opId,
          payload,
          now);
      enqueueKafkaOutbox(
          "PaymentSession",
          session.id().value(),
          saved.getVersion(),
          "PaymentCollected",
          "ticketing.payment.events.v1",
          session.bookingId().toString(),
          opId,
          payload,
          now);
    }
    return hydrate(saved);
  }

  @Override
  public Optional<PaymentClosureTombstone> findClosureTombstone(UUID bookingId) {
    return tombstoneRepository
        .findById(bookingId)
        .map(
            row ->
                new PaymentClosureTombstone(
                    row.getBookingId(), row.getClosedReason(), row.getClosedAt()));
  }

  @Override
  public PaymentClosureTombstone saveClosureTombstone(PaymentClosureTombstone tombstone) {
    PaymentClosureTombstoneJpaEntity saved =
        tombstoneRepository.saveAndFlush(
            new PaymentClosureTombstoneJpaEntity(
                tombstone.bookingId(), tombstone.closedReason(), tombstone.closedAt()));
    return new PaymentClosureTombstone(
        saved.getBookingId(), saved.getClosedReason(), saved.getClosedAt());
  }

  @Override
  public boolean isPerformanceGateClosed(UUID performanceId) {
    return performanceGateRepository
        .findById(performanceId)
        .map(gate -> "CLOSED".equalsIgnoreCase(gate.getGateStatus()))
        .orElse(false);
  }

  @Override
  public void closePerformanceGate(UUID performanceId, Instant now) {
    PerformancePaymentGateJpaEntity gate =
        performanceGateRepository
            .findById(performanceId)
            .orElseGet(() -> new PerformancePaymentGateJpaEntity(performanceId, "CLOSED", now));
    gate.setGateStatus("CLOSED");
    gate.setUpdatedAt(now);
    performanceGateRepository.saveAndFlush(gate);
  }

  @Override
  public boolean recordWebhookInboxIfAbsent(
      ProviderCode providerCode, String providerEventId, boolean verified, String payloadJson) {
    Instant now = clock.instant();
    return webhookInboxRepository.insertIgnore(
            UuidPaymentIdGenerator.nextUuidV7(),
            providerCode.value(),
            providerEventId,
            verified,
            payloadJson == null ? "" : payloadJson,
            now)
        > 0;
  }

  @Override
  public void recordQuarantine(
      UUID paymentSessionId, UUID bookingId, ProviderCode providerCode, String reason) {
    Instant now = clock.instant();
    quarantineRepository.saveAndFlush(
        new PaymentQuarantineJpaEntity(
            UuidPaymentIdGenerator.nextUuidV7(),
            paymentSessionId,
            bookingId,
            providerCode.value(),
            reason,
            "OPEN",
            now,
            null));
    metrics.recordQuarantined();
    String safeReason = reason == null ? "QUARANTINED" : reason.replace("\"", "");
    String payload =
        "{\"eventType\":\"PaymentQuarantined\",\"bookingId\":\""
            + bookingId
            + "\",\"paymentSessionId\":\""
            + paymentSessionId
            + "\",\"outcomeType\":\"QUARANTINED\",\"detail\":\""
            + safeReason
            + "\",\"occurredAt\":\""
            + now
            + "\"}";
    UUID opId = UuidPaymentIdGenerator.nextUuidV7();
    enqueueSqsOutbox(
        "PaymentSession",
        paymentSessionId,
        0L,
        "PaymentOutcomeReported",
        "booking.commands.fifo",
        "booking:" + bookingId,
        opId,
        payload,
        now);
    enqueueKafkaOutbox(
        "PaymentSession",
        paymentSessionId,
        0L,
        "PaymentQuarantined",
        "ticketing.payment.events.v1",
        bookingId.toString(),
        opId,
        payload,
        now);
  }

  @Override
  public Optional<RefundOperation> findRefundById(UUID refundId) {
    return refundRepository.findById(refundId).map(this::toRefundDomain);
  }

  @Override
  public Optional<RefundOperation> findRefundByIdForUpdate(UUID refundId) {
    return refundRepository.findByIdForUpdate(refundId).map(this::toRefundDomain);
  }

  @Override
  public Optional<RefundOperation> findRefundByIdempotencyKey(String idempotencyKey) {
    return refundRepository.findByIdempotencyKey(idempotencyKey).map(this::toRefundDomain);
  }

  @Override
  public Optional<RefundOperation> findRefundByIdempotencyKeyForUpdate(String idempotencyKey) {
    return refundRepository.findByIdempotencyKeyForUpdate(idempotencyKey).map(this::toRefundDomain);
  }

  @Override
  public List<RefundOperation> findRefundsBySessionId(UUID paymentSessionId) {
    return refundRepository.findByPaymentSessionId(paymentSessionId).stream()
        .map(this::toRefundDomain)
        .toList();
  }

  @Override
  public RefundOperation saveRefund(UUID paymentSessionId, UUID bookingId, RefundOperation refund) {
    RefundOperationJpaEntity existing = refundRepository.findById(refund.id().value()).orElse(null);
    boolean newlyConfirmed =
        refund.status() == RefundStatus.CONFIRMED
            && (existing == null || !"CONFIRMED".equals(existing.getStatus()));
    boolean newlyFailed =
        refund.status() == RefundStatus.FAILED
            && (existing == null || !"FAILED".equals(existing.getStatus()));
    RefundOperationJpaEntity saved;
    if (existing == null) {
      saved =
          refundRepository.saveAndFlush(
              new RefundOperationJpaEntity(
                  refund.id().value(),
                  paymentSessionId,
                  bookingId,
                  refund.providerCode().value(),
                  refund.amount().amountMinorUnits(),
                  refund.amount().currency(),
                  refund.idempotencyKey(),
                  refund.providerRefundReference(),
                  refund.status().name(),
                  refund.reason(),
                  refund.createdAt(),
                  refund.updatedAt()));
    } else {
      existing.setProviderRefundReference(refund.providerRefundReference());
      existing.setStatus(refund.status().name());
      existing.setUpdatedAt(refund.updatedAt());
      saved = refundRepository.saveAndFlush(existing);
    }
    if (newlyConfirmed) {
      Instant now = clock.instant();
      metrics.recordRefundSucceeded(refund.providerCode().value());
      String ref =
          refund.providerRefundReference() != null
              ? refund.providerRefundReference().replace("\"", "")
              : refund.id().value().toString();
      String payload =
          "{\"eventType\":\"RefundSettled\",\"bookingId\":\""
              + bookingId
              + "\",\"refundId\":\""
              + refund.id().value()
              + "\",\"providerRefundReference\":\""
              + ref
              + "\",\"occurredAt\":\""
              + now
              + "\"}";
      UUID opId = UuidPaymentIdGenerator.nextUuidV7();
      enqueueSqsOutbox(
          "RefundOperation",
          refund.id().value(),
          0L,
          "RefundSettled",
          "booking.commands.fifo",
          "booking:" + bookingId,
          opId,
          payload,
          now);
      enqueueKafkaOutbox(
          "RefundOperation",
          refund.id().value(),
          0L,
          "RefundSettled",
          "ticketing.payment.events.v1",
          bookingId.toString(),
          opId,
          payload,
          now);
    } else if (newlyFailed) {
      recordQuarantine(
          paymentSessionId,
          bookingId,
          refund.providerCode(),
          "REFUND_FAILED:" + (refund.reason() == null ? "PROVIDER_REJECTED" : refund.reason()));
    }
    return toRefundDomain(saved);
  }

  @Override
  public Optional<ReleaseAuthorization> findReleaseAuthorizationByBookingId(UUID bookingId) {
    return releaseAuthorizationRepository
        .findByBookingId(bookingId)
        .map(
            row ->
                new ReleaseAuthorization(
                    row.getId(),
                    row.getBookingId(),
                    row.getPaymentSessionId(),
                    row.getReason(),
                    row.getAuthorizedAt()));
  }

  @Override
  public ReleaseAuthorization saveReleaseAuthorization(ReleaseAuthorization authorization) {
    ReleaseAuthorizationJpaEntity saved =
        releaseAuthorizationRepository.saveAndFlush(
            new ReleaseAuthorizationJpaEntity(
                authorization.id(),
                authorization.bookingId(),
                authorization.paymentSessionId(),
                authorization.reason(),
                authorization.authorizedAt()));
    metrics.recordSafeReleaseAuthorized();
    String payload =
        "{\"eventType\":\"ReleaseAuthorized\",\"bookingId\":\""
            + saved.getBookingId()
            + "\",\"outcomeType\":\"RELEASE_AUTHORIZED\",\"releaseAuthorizationId\":\""
            + saved.getId()
            + "\",\"occurredAt\":\""
            + saved.getAuthorizedAt()
            + "\"}";
    UUID opId = UuidPaymentIdGenerator.nextUuidV7();
    enqueueSqsOutbox(
        "ReleaseAuthorization",
        saved.getId(),
        0L,
        "PaymentOutcomeReported",
        "booking.commands.fifo",
        "booking:" + saved.getBookingId(),
        opId,
        payload,
        saved.getAuthorizedAt());
    enqueueKafkaOutbox(
        "ReleaseAuthorization",
        saved.getId(),
        0L,
        "ReleaseAuthorized",
        "ticketing.payment.events.v1",
        saved.getBookingId().toString(),
        opId,
        payload,
        saved.getAuthorizedAt());
    return new ReleaseAuthorization(
        saved.getId(),
        saved.getBookingId(),
        saved.getPaymentSessionId(),
        saved.getReason(),
        saved.getAuthorizedAt());
  }

  private void enqueueSqsOutbox(
      String aggregateType,
      UUID aggregateId,
      long aggregateVersion,
      String eventType,
      String queueName,
      String groupKey,
      UUID opId,
      String payloadJson,
      Instant now) {
    long seq = sqsCursorRepository.allocateNextSequence(groupKey, now);
    outboxRepository.saveAndFlush(
        new PaymentOutboxJpaEntity(
            UuidPaymentIdGenerator.nextUuidV7(),
            aggregateType,
            aggregateId,
            aggregateVersion,
            eventType,
            "SQS",
            queueName,
            groupKey,
            seq,
            opId,
            payloadJson,
            now));
  }

  private void enqueueKafkaOutbox(
      String aggregateType,
      UUID aggregateId,
      long aggregateVersion,
      String eventType,
      String topic,
      String partitionKey,
      UUID opId,
      String payloadJson,
      Instant now) {
    long seq = kafkaCursorRepository.allocateNextSequence(partitionKey, now);
    kafkaOutboxRepository.saveAndFlush(
        new PaymentKafkaOutboxJpaEntity(
            UuidPaymentIdGenerator.nextUuidV7(),
            aggregateType,
            aggregateId,
            aggregateVersion,
            eventType,
            topic,
            partitionKey,
            seq,
            opId,
            opId,
            payloadJson,
            now));
  }

  private RefundOperation toRefundDomain(RefundOperationJpaEntity row) {
    return RefundOperation.reconstitute(
        new RefundOperationId(row.getId()),
        ProviderCode.of(row.getProviderCode()),
        new PaymentMoney(row.getAmountMinorUnits(), row.getCurrency()),
        row.getReason(),
        RefundStatus.valueOf(row.getStatus()),
        row.getProviderRefundReference(),
        row.getIdempotencyKey(),
        row.getCreatedAt(),
        row.getUpdatedAt());
  }

  private PaymentSession hydrate(PaymentSessionJpaEntity entity) {
    List<PaymentAttempt> attempts =
        attemptRepository.findByPaymentSessionIdOrderByAttemptNumberAsc(entity.getId()).stream()
            .map(
                row ->
                    PaymentAttempt.reconstitute(
                        new PaymentAttemptId(row.getId()),
                        ProviderCode.of(row.getProviderCode()),
                        row.getAttemptNumber(),
                        row.getIdempotencyKey(),
                        row.getProviderReference(),
                        AttemptStatus.valueOf(row.getStatus()),
                        row.getFailureReason(),
                        row.getVersion(),
                        row.getCreatedAt(),
                        row.getUpdatedAt()))
            .toList();
    return PaymentSession.reconstitute(
        new PaymentSessionId(entity.getId()),
        entity.getBookingId(),
        entity.getPerformanceId(),
        entity.getCustomerId(),
        new PaymentMoney(entity.getAmountMinorUnits(), entity.getCurrency()),
        entity.getCheckoutDeadline(),
        InitiationGateStatus.valueOf(entity.getInitiationGateStatus()),
        CollectionStatus.valueOf(entity.getCollectionStatus()),
        entity.getActiveProviderCode() == null
            ? null
            : ProviderCode.of(entity.getActiveProviderCode()),
        entity.getCollectedProviderCode() == null
            ? null
            : ProviderCode.of(entity.getCollectedProviderCode()),
        entity.getVersion(),
        entity.getCreatedAt(),
        entity.getUpdatedAt(),
        attempts);
  }
}
