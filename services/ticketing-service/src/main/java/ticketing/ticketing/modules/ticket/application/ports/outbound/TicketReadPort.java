package ticketing.ticketing.modules.ticket.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.application.models.TicketCredentialView;
import ticketing.ticketing.modules.ticket.application.models.TicketSummary;

public interface TicketReadPort {
  Optional<TicketCredentialView> findCredentialByTicketId(UUID ticketId);

  List<TicketSummary> listByCustomer(UUID customerId);

  default Optional<BookingEntitlementStatusView> findEntitlementStatusByBookingId(UUID bookingId) {
    return Optional.empty();
  }

  default List<BookingEntitlementStatusView> listAllEntitlementStatuses() {
    return List.of();
  }

  record BookingEntitlementStatusView(
      UUID bookingId,
      UUID performanceId,
      UUID customerId,
      String entitlementStatus,
      String availabilityStatus,
      Instant availableVerifiedAt,
      Instant blockedAt,
      int ticketCount,
      long version) {}
}
