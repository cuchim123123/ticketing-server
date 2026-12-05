package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.application.models.TicketCredentialView;
import ticketing.ticketing.modules.ticket.application.models.TicketSummary;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketReadPort;

public final class JpaTicketReadDao implements TicketReadPort {
  private final SpringDataTicketRepository ticketRepo;
  private final SpringDataBookingEntitlementRepository entitlementRepo;
  private final SpringDataPerformanceGateRepository gateRepo;

  public JpaTicketReadDao(
      SpringDataTicketRepository ticketRepo,
      SpringDataBookingEntitlementRepository entitlementRepo,
      SpringDataPerformanceGateRepository gateRepo) {
    this.ticketRepo = Objects.requireNonNull(ticketRepo, "ticketRepo required");
    this.entitlementRepo = Objects.requireNonNull(entitlementRepo, "entitlementRepo required");
    this.gateRepo = Objects.requireNonNull(gateRepo, "gateRepo required");
  }

  @Override
  public Optional<TicketCredentialView> findCredentialByTicketId(UUID ticketId) {
    return ticketRepo
        .findById(ticketId)
        .map(
            t -> {
              Optional<BookingEntitlementJpaEntity> ent =
                  entitlementRepo.findById(t.getBookingId());
              String entStatus =
                  ent.map(BookingEntitlementJpaEntity::getEntitlementStatus).orElse("BLOCKED");
              String availabilityStatus =
                  ent.map(BookingEntitlementJpaEntity::getAvailabilityStatus).orElse("BLOCKED");
              Optional<PerformanceGateJpaEntity> gate = gateRepo.findById(t.getPerformanceId());
              String gateStatus =
                  gate.map(PerformanceGateJpaEntity::getGateStatus).orElse("CLOSED");
              Instant checkInClosesAt =
                  gate.map(PerformanceGateJpaEntity::getCheckInClosesAt).orElse(null);
              return new TicketCredentialView(
                  t.getId(),
                  t.getBookingId(),
                  t.getPerformanceId(),
                  t.getCategoryId(),
                  t.getCustomerId(),
                  t.getStatus(),
                  entStatus,
                  availabilityStatus,
                  gateStatus,
                  checkInClosesAt,
                  t.getCredentialVersion(),
                  t.getCredentialKeyId(),
                  t.getCredentialJws(),
                  t.getIssuedAt());
            });
  }

  @Override
  public List<TicketSummary> listByCustomer(UUID customerId) {
    return ticketRepo.findByCustomerIdOrderByIssuedAtDesc(customerId).stream()
        .map(
            t ->
                new TicketSummary(
                    t.getId(),
                    t.getBookingId(),
                    t.getPerformanceId(),
                    t.getCategoryId(),
                    t.getCustomerId(),
                    t.getLineIndex(),
                    t.getOrdinal(),
                    t.getStatus(),
                    t.getCredentialVersion(),
                    t.getIssuedAt()))
        .toList();
  }

  @Override
  public Optional<BookingEntitlementStatusView> findEntitlementStatusByBookingId(UUID bookingId) {
    return entitlementRepo.findById(bookingId).map(this::toEntitlementStatus);
  }

  @Override
  public List<BookingEntitlementStatusView> listAllEntitlementStatuses() {
    return entitlementRepo.findAll().stream().map(this::toEntitlementStatus).toList();
  }

  private BookingEntitlementStatusView toEntitlementStatus(BookingEntitlementJpaEntity e) {
    int ticketCount =
        ticketRepo.findByBookingIdOrderByLineIndexAscOrdinalAsc(e.getBookingId()).size();
    Instant blockedAt = "BLOCKED".equals(e.getEntitlementStatus()) ? e.getUpdatedAt() : null;
    return new BookingEntitlementStatusView(
        e.getBookingId(),
        e.getPerformanceId(),
        e.getCustomerId(),
        e.getEntitlementStatus(),
        e.getAvailabilityStatus(),
        e.getAvailableVerifiedAt(),
        blockedAt,
        ticketCount,
        e.getVersion());
  }
}
