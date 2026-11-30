package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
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
  private final SpringDataWebhookInboxRepository webhookInboxRepository;
  private final SpringDataPaymentQuarantineRepository quarantineRepository;
  private final SpringDataRefundOperationRepository refundRepository;
  private final SpringDataReleaseAuthorizationRepository releaseAuthorizationRepository;
  private final Clock clock;

  public JpaPaymentSessionRepository(
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      SpringDataClosureTombstoneRepository tombstoneRepository,
      SpringDataWebhookInboxRepository webhookInboxRepository,
      SpringDataPaymentQuarantineRepository quarantineRepository,
      SpringDataRefundOperationRepository refundRepository,
      SpringDataReleaseAuthorizationRepository releaseAuthorizationRepository,
      Clock clock) {
    this.sessionRepository = Objects.requireNonNull(sessionRepository, "sessionRepository");
    this.attemptRepository = Objects.requireNonNull(attemptRepository, "attemptRepository");
    this.tombstoneRepository = Objects.requireNonNull(tombstoneRepository, "tombstoneRepository");
    this.webhookInboxRepository =
        Objects.requireNonNull(webhookInboxRepository, "webhookInboxRepository");
    this.quarantineRepository =
        Objects.requireNonNull(quarantineRepository, "quarantineRepository");
    this.refundRepository = Objects.requireNonNull(refundRepository, "refundRepository");
    this.releaseAuthorizationRepository =
        Objects.requireNonNull(releaseAuthorizationRepository, "releaseAuthorizationRepository");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  @Override
  public Optional<PaymentSession> findByBookingId(UUID bookingId) {
    return sessionRepository.findByBookingId(bookingId).map(this::hydrate);
  }

  @Override
  public Optional<PaymentSession> findByAttemptId(PaymentAttemptId attemptId) {
    return attemptRepository
        .findById(attemptId.value())
        .flatMap(a -> sessionRepository.findById(a.getPaymentSessionId()))
        .map(this::hydrate);
  }

  @Override
  public PaymentSession save(PaymentSession session) {
    PaymentSessionJpaEntity existing =
        sessionRepository.findById(session.id().value()).orElse(null);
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
                  session.version(),
                  session.createdAt(),
                  session.updatedAt()));
    } else {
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
  public boolean recordWebhookInboxIfAbsent(
      ProviderCode providerCode, String providerEventId, boolean verified, String payloadJson) {
    if (webhookInboxRepository.existsByProviderCodeAndProviderEventId(
        providerCode.value(), providerEventId)) {
      return false;
    }
    Instant now = clock.instant();
    webhookInboxRepository.saveAndFlush(
        new ProviderWebhookInboxJpaEntity(
            UUID.randomUUID(),
            providerCode.value(),
            providerEventId,
            verified,
            payloadJson == null ? "" : payloadJson,
            now,
            now));
    return true;
  }

  @Override
  public void recordQuarantine(
      UUID paymentSessionId, UUID bookingId, ProviderCode providerCode, String reason) {
    quarantineRepository.saveAndFlush(
        new PaymentQuarantineJpaEntity(
            UUID.randomUUID(),
            paymentSessionId,
            bookingId,
            providerCode.value(),
            reason,
            "OPEN",
            clock.instant(),
            null));
  }

  @Override
  public Optional<RefundOperation> findRefundByIdempotencyKey(String idempotencyKey) {
    return refundRepository.findByIdempotencyKey(idempotencyKey).map(this::toRefundDomain);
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
    return new ReleaseAuthorization(
        saved.getId(),
        saved.getBookingId(),
        saved.getPaymentSessionId(),
        saved.getReason(),
        saved.getAuthorizedAt());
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
