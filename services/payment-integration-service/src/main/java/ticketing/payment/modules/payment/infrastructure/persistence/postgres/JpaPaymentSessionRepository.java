package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.transaction.annotation.Transactional;
import ticketing.payment.modules.payment.application.models.PaymentProviderView;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.entities.PaymentAttempt;
import ticketing.payment.modules.payment.domain.valueobjects.AttemptStatus;
import ticketing.payment.modules.payment.domain.valueobjects.CollectionStatus;
import ticketing.payment.modules.payment.domain.valueobjects.InitiationGateStatus;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentAttemptId;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentClosureTombstone;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentMoney;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentSessionId;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;

public class JpaPaymentSessionRepository implements PaymentSessionRepository {
  private final SpringDataPaymentSessionRepository sessionRepository;
  private final SpringDataPaymentAttemptRepository attemptRepository;
  private final SpringDataClosureTombstoneRepository tombstoneRepository;
  private final SpringDataWebhookInboxRepository webhookInboxRepository;
  private final SpringDataPaymentQuarantineRepository quarantineRepository;
  private final Clock clock;

  public JpaPaymentSessionRepository(
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      SpringDataClosureTombstoneRepository tombstoneRepository,
      SpringDataWebhookInboxRepository webhookInboxRepository,
      SpringDataPaymentQuarantineRepository quarantineRepository,
      Clock clock) {
    this.sessionRepository = Objects.requireNonNull(sessionRepository, "sessionRepository");
    this.attemptRepository = Objects.requireNonNull(attemptRepository, "attemptRepository");
    this.tombstoneRepository = Objects.requireNonNull(tombstoneRepository, "tombstoneRepository");
    this.webhookInboxRepository =
        Objects.requireNonNull(webhookInboxRepository, "webhookInboxRepository");
    this.quarantineRepository =
        Objects.requireNonNull(quarantineRepository, "quarantineRepository");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  @Override
  @Transactional(readOnly = true)
  public Optional<PaymentSession> findByBookingId(UUID bookingId) {
    return sessionRepository.findByBookingId(bookingId).map(this::hydrate);
  }

  @Override
  @Transactional(readOnly = true)
  public Optional<PaymentSession> findByAttemptId(PaymentAttemptId attemptId) {
    return attemptRepository
        .findById(attemptId.value())
        .flatMap(a -> sessionRepository.findById(a.getPaymentSessionId()))
        .map(this::hydrate);
  }

  @Override
  @Transactional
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
  @Transactional(readOnly = true)
  public Optional<PaymentClosureTombstone> findClosureTombstone(UUID bookingId) {
    return tombstoneRepository
        .findById(bookingId)
        .map(
            row ->
                new PaymentClosureTombstone(
                    row.getBookingId(), row.getClosedReason(), row.getClosedAt()));
  }

  @Override
  @Transactional
  public PaymentClosureTombstone saveClosureTombstone(PaymentClosureTombstone tombstone) {
    PaymentClosureTombstoneJpaEntity saved =
        tombstoneRepository.saveAndFlush(
            new PaymentClosureTombstoneJpaEntity(
                tombstone.bookingId(), tombstone.closedReason(), tombstone.closedAt()));
    return new PaymentClosureTombstone(
        saved.getBookingId(), saved.getClosedReason(), saved.getClosedAt());
  }

  @Override
  @Transactional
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
  @Transactional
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
  @Transactional(readOnly = true)
  public List<PaymentProviderView.QuarantineView> listQuarantined() {
    return quarantineRepository.findAllByOrderByCreatedAtDesc().stream()
        .map(
            row ->
                new PaymentProviderView.QuarantineView(
                    row.getId(),
                    row.getPaymentSessionId(),
                    row.getBookingId(),
                    row.getProviderCode(),
                    row.getReason(),
                    row.getStatus(),
                    row.getCreatedAt(),
                    row.getResolvedAt()))
        .toList();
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
