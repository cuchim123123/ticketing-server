package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.payment.modules.payment.application.models.PaymentProviderView;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentReadPort;

public final class JpaPaymentReadDao implements PaymentReadPort {
  private static final String GATE_CLOSED = "CLOSED";
  private static final String COLLECTION_NOT_COLLECTED = "NOT_COLLECTED";

  private final SpringDataPaymentSessionRepository sessionRepository;
  private final SpringDataPaymentAttemptRepository attemptRepository;
  private final SpringDataPaymentQuarantineRepository quarantineRepository;
  private final SpringDataPerformancePaymentGateRepository performanceGateRepository;

  public JpaPaymentReadDao(
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      SpringDataPaymentQuarantineRepository quarantineRepository) {
    this(sessionRepository, attemptRepository, quarantineRepository, null);
  }

  public JpaPaymentReadDao(
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      SpringDataPaymentQuarantineRepository quarantineRepository,
      SpringDataPerformancePaymentGateRepository performanceGateRepository) {
    this.sessionRepository = Objects.requireNonNull(sessionRepository, "sessionRepository");
    this.attemptRepository = Objects.requireNonNull(attemptRepository, "attemptRepository");
    this.quarantineRepository =
        Objects.requireNonNull(quarantineRepository, "quarantineRepository");
    this.performanceGateRepository = performanceGateRepository;
  }

  @Override
  public Optional<PaymentProviderView.SessionView> findSessionByBookingId(UUID bookingId) {
    return sessionRepository.findByBookingId(bookingId).map(this::toSessionView);
  }

  @Override
  public Optional<PerformancePaymentGateView> findPerformancePaymentGate(UUID performanceId) {
    if (performanceGateRepository == null) {
      return Optional.empty();
    }
    return performanceGateRepository
        .findById(performanceId)
        .map(
            g ->
                new PerformancePaymentGateView(
                    g.getPerformanceId(), g.getGateStatus(), g.getUpdatedAt()));
  }

  @Override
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

  private PaymentProviderView.SessionView toSessionView(PaymentSessionJpaEntity entity) {
    List<PaymentAttemptJpaEntity> attemptEntities =
        attemptRepository.findByPaymentSessionIdOrderByAttemptNumberAsc(entity.getId());
    List<PaymentProviderView.AttemptView> attempts =
        attemptEntities.stream()
            .map(
                row ->
                    new PaymentProviderView.AttemptView(
                        row.getId(),
                        row.getProviderCode(),
                        row.getAttemptNumber(),
                        row.getIdempotencyKey(),
                        row.getProviderReference(),
                        row.getStatus(),
                        row.isDefinitivelyNonCollectible(),
                        row.getFailureReason(),
                        row.getCreatedAt(),
                        row.getUpdatedAt()))
            .toList();
    boolean safeForUnpaidRelease =
        GATE_CLOSED.equals(entity.getInitiationGateStatus())
            && COLLECTION_NOT_COLLECTED.equals(entity.getCollectionStatus())
            && attemptEntities.stream()
                .allMatch(PaymentAttemptJpaEntity::isDefinitivelyNonCollectible);
    return new PaymentProviderView.SessionView(
        entity.getId(),
        entity.getBookingId(),
        entity.getPerformanceId(),
        entity.getCustomerId(),
        entity.getAmountMinorUnits(),
        entity.getCurrency(),
        entity.getInitiationGateStatus(),
        entity.getCollectionStatus(),
        entity.getActiveProviderCode(),
        entity.getCollectedProviderCode(),
        safeForUnpaidRelease,
        entity.getVersion(),
        entity.getCreatedAt(),
        entity.getUpdatedAt(),
        attempts);
  }
}
