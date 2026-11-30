package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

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

  public JpaTicketReadDao(
      SpringDataTicketRepository ticketRepo,
      SpringDataBookingEntitlementRepository entitlementRepo) {
    this.ticketRepo = Objects.requireNonNull(ticketRepo, "ticketRepo required");
    this.entitlementRepo = Objects.requireNonNull(entitlementRepo, "entitlementRepo required");
  }

  @Override
  public Optional<TicketCredentialView> findCredentialByTicketId(UUID ticketId) {
    return ticketRepo
        .findById(ticketId)
        .map(
            t -> {
              String entStatus =
                  entitlementRepo
                      .findById(t.getBookingId())
                      .map(BookingEntitlementJpaEntity::getEntitlementStatus)
                      .orElse("BLOCKED");
              return new TicketCredentialView(
                  t.getId(),
                  t.getBookingId(),
                  t.getPerformanceId(),
                  t.getCategoryId(),
                  t.getCustomerId(),
                  t.getStatus(),
                  entStatus,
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
}
