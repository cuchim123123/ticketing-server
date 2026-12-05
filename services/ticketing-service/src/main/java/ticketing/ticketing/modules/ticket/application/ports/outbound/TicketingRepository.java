package ticketing.ticketing.modules.ticket.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.domain.aggregates.BookingEntitlement;
import ticketing.ticketing.modules.ticket.domain.aggregates.PerformanceGate;
import ticketing.ticketing.modules.ticket.domain.entities.Ticket;

public interface TicketingRepository {
  Optional<PerformanceGate> findGate(UUID performanceId);

  Optional<PerformanceGate> findGateForShare(UUID performanceId);

  Optional<PerformanceGate> findGateForUpdate(UUID performanceId);

  PerformanceGate saveGate(PerformanceGate gate);

  Optional<BookingEntitlement> findEntitlement(UUID bookingId);

  Optional<BookingEntitlement> findEntitlementForUpdate(UUID bookingId);

  List<BookingEntitlement> findEntitlementsByPerformance(UUID performanceId);

  List<BookingEntitlement> findCreatedEntitlementsOlderThan(Instant cutoff, int limit);

  BookingEntitlement saveEntitlement(BookingEntitlement entitlement);

  List<Ticket> findTicketsByBooking(UUID bookingId);

  Optional<Ticket> findTicketById(UUID ticketId);

  List<Ticket> saveAllTickets(List<Ticket> tickets);

  boolean markTicketUsedAtomically(
      UUID ticketId, UUID performanceId, UUID gateOperatorId, Instant checkedInAt);

  int blockUnusedTicketsByBooking(UUID bookingId, Instant now);

  int blockActiveEntitlementsByPerformance(UUID performanceId, String reason, Instant now);

  int blockUnusedTicketsByPerformance(UUID performanceId, Instant now);

  boolean recordInboxOnce(
      UUID messageId, String producer, UUID operationId, String messageType, Instant now);

  void enqueueOutbox(
      UUID id,
      String aggregateType,
      UUID aggregateId,
      long aggregateVersion,
      String eventType,
      String destinationType,
      String topicOrQueue,
      String partitionOrGroupKey,
      UUID operationId,
      String payloadJson,
      Instant now);
}
