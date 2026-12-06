package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.PageRequest;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.domain.aggregates.BookingEntitlement;
import ticketing.ticketing.modules.ticket.domain.aggregates.PerformanceGate;
import ticketing.ticketing.modules.ticket.domain.entities.Ticket;
import ticketing.ticketing.modules.ticket.domain.valueobjects.AvailabilityStatus;
import ticketing.ticketing.modules.ticket.domain.valueobjects.EntitlementStatus;
import ticketing.ticketing.modules.ticket.domain.valueobjects.GateStatus;
import ticketing.ticketing.modules.ticket.domain.valueobjects.TicketStatus;

public final class JpaTicketingRepository implements TicketingRepository {
  private final SpringDataPerformanceGateRepository gateRepo;
  private final SpringDataBookingEntitlementRepository entitlementRepo;
  private final SpringDataTicketRepository ticketRepo;
  private final SpringDataTicketCheckInRepository checkInRepo;
  private final SpringDataTicketingOutboxRepository outboxRepo;
  private final SpringDataTicketingInboxRepository inboxRepo;
  private final SpringDataTicketingOutboxGroupCursorRepository sqsCursorRepo;
  private final SpringDataTicketingKafkaOutboxRepository kafkaOutboxRepo;
  private final SpringDataTicketingKafkaOutboxCursorRepository kafkaCursorRepo;

  public JpaTicketingRepository(
      SpringDataPerformanceGateRepository gateRepo,
      SpringDataBookingEntitlementRepository entitlementRepo,
      SpringDataTicketRepository ticketRepo,
      SpringDataTicketCheckInRepository checkInRepo,
      SpringDataTicketingOutboxRepository outboxRepo,
      SpringDataTicketingInboxRepository inboxRepo,
      SpringDataTicketingOutboxGroupCursorRepository sqsCursorRepo,
      SpringDataTicketingKafkaOutboxRepository kafkaOutboxRepo,
      SpringDataTicketingKafkaOutboxCursorRepository kafkaCursorRepo) {
    this.gateRepo = Objects.requireNonNull(gateRepo, "gateRepo required");
    this.entitlementRepo = Objects.requireNonNull(entitlementRepo, "entitlementRepo required");
    this.ticketRepo = Objects.requireNonNull(ticketRepo, "ticketRepo required");
    this.checkInRepo = Objects.requireNonNull(checkInRepo, "checkInRepo required");
    this.outboxRepo = Objects.requireNonNull(outboxRepo, "outboxRepo required");
    this.inboxRepo = Objects.requireNonNull(inboxRepo, "inboxRepo required");
    this.sqsCursorRepo = Objects.requireNonNull(sqsCursorRepo, "sqsCursorRepo required");
    this.kafkaOutboxRepo = Objects.requireNonNull(kafkaOutboxRepo, "kafkaOutboxRepo required");
    this.kafkaCursorRepo = Objects.requireNonNull(kafkaCursorRepo, "kafkaCursorRepo required");
  }

  @Override
  public Optional<PerformanceGate> findGate(UUID performanceId) {
    return gateRepo.findById(performanceId).map(this::toGateDomain);
  }

  @Override
  public Optional<PerformanceGate> findGateForShare(UUID performanceId) {
    return gateRepo.findByIdForShare(performanceId).map(this::toGateDomain);
  }

  @Override
  public Optional<PerformanceGate> findGateForUpdate(UUID performanceId) {
    return gateRepo.findByIdForUpdate(performanceId).map(this::toGateDomain);
  }

  @Override
  public PerformanceGate saveGate(PerformanceGate gate) {
    PerformanceGateJpaEntity existing = gateRepo.findById(gate.performanceId()).orElse(null);
    PerformanceGateJpaEntity saved;
    if (existing == null) {
      saved =
          gateRepo.saveAndFlush(
              new PerformanceGateJpaEntity(
                  gate.performanceId(),
                  gate.gateStatus().name(),
                  gate.checkInOpensAt(),
                  gate.checkInClosesAt(),
                  gate.cancellationEnabled(),
                  gate.cancellationDeadline(),
                  gate.version(),
                  gate.updatedAt()));
    } else {
      if (existing.getVersion() != gate.version()) {
        throw new ObjectOptimisticLockingFailureException(
            PerformanceGateJpaEntity.class, gate.performanceId());
      }
      existing.setGateStatus(gate.gateStatus().name());
      existing.setCheckInOpensAt(gate.checkInOpensAt());
      existing.setCheckInClosesAt(gate.checkInClosesAt());
      existing.setCancellationEnabled(gate.cancellationEnabled());
      existing.setCancellationDeadline(gate.cancellationDeadline());
      existing.setUpdatedAt(gate.updatedAt());
      saved = gateRepo.saveAndFlush(existing);
    }
    return toGateDomain(saved);
  }

  @Override
  public Optional<BookingEntitlement> findEntitlement(UUID bookingId) {
    return entitlementRepo.findById(bookingId).map(this::toEntitlementDomain);
  }

  @Override
  public Optional<BookingEntitlement> findEntitlementForUpdate(UUID bookingId) {
    return entitlementRepo.findByIdForUpdate(bookingId).map(this::toEntitlementDomain);
  }

  @Override
  public List<BookingEntitlement> findEntitlementsByPerformance(UUID performanceId) {
    return entitlementRepo.findByPerformanceId(performanceId).stream()
        .map(this::toEntitlementDomain)
        .toList();
  }

  @Override
  public List<BookingEntitlement> findCreatedEntitlementsOlderThan(Instant cutoff, int limit) {
    return entitlementRepo.findStaleCreated(cutoff, PageRequest.of(0, Math.max(1, limit))).stream()
        .map(this::toEntitlementDomain)
        .toList();
  }

  @Override
  public BookingEntitlement saveEntitlement(BookingEntitlement entitlement) {
    BookingEntitlementJpaEntity existing =
        entitlementRepo.findById(entitlement.bookingId()).orElse(null);
    BookingEntitlementJpaEntity saved;
    if (existing == null) {
      saved =
          entitlementRepo.saveAndFlush(
              new BookingEntitlementJpaEntity(
                  entitlement.bookingId(),
                  entitlement.performanceId(),
                  entitlement.customerId(),
                  entitlement.expectedQuantity(),
                  entitlement.entitlementStatus().name(),
                  entitlement.availabilityStatus().name(),
                  entitlement.availableVerifiedAt(),
                  entitlement.blockedReason(),
                  entitlement.version(),
                  entitlement.createdAt(),
                  entitlement.updatedAt()));
    } else {
      if (existing.getVersion() != entitlement.version()) {
        throw new ObjectOptimisticLockingFailureException(
            BookingEntitlementJpaEntity.class, entitlement.bookingId());
      }
      existing.setEntitlementStatus(entitlement.entitlementStatus().name());
      existing.setAvailabilityStatus(entitlement.availabilityStatus().name());
      existing.setAvailableVerifiedAt(entitlement.availableVerifiedAt());
      existing.setBlockedReason(entitlement.blockedReason());
      existing.setUpdatedAt(entitlement.updatedAt());
      saved = entitlementRepo.saveAndFlush(existing);
    }
    return toEntitlementDomain(saved);
  }

  @Override
  public List<Ticket> findTicketsByBooking(UUID bookingId) {
    return ticketRepo.findByBookingIdOrderByLineIndexAscOrdinalAsc(bookingId).stream()
        .map(this::toTicketDomain)
        .toList();
  }

  @Override
  public Optional<Ticket> findTicketById(UUID ticketId) {
    return ticketRepo.findById(ticketId).map(this::toTicketDomain);
  }

  @Override
  public List<Ticket> saveAllTickets(List<Ticket> tickets) {
    List<Ticket> results = new ArrayList<>(tickets.size());
    for (Ticket t : tickets) {
      TicketJpaEntity existing = ticketRepo.findById(t.id()).orElse(null);
      TicketJpaEntity saved;
      if (existing == null) {
        saved =
            ticketRepo.saveAndFlush(
                new TicketJpaEntity(
                    t.id(),
                    t.bookingId(),
                    t.performanceId(),
                    t.categoryId(),
                    t.customerId(),
                    t.lineIndex(),
                    t.ordinal(),
                    t.status().name(),
                    t.credentialVersion(),
                    t.credentialKeyId(),
                    t.credentialJws(),
                    t.issuedAt(),
                    t.updatedAt()));
      } else {
        existing.setStatus(t.status().name());
        existing.setUpdatedAt(t.updatedAt());
        saved = ticketRepo.saveAndFlush(existing);
      }
      results.add(toTicketDomain(saved));
    }
    return List.copyOf(results);
  }

  @Override
  public boolean markTicketUsedAtomically(
      UUID ticketId, UUID performanceId, UUID gateOperatorId, Instant checkedInAt) {
    int updated = ticketRepo.transitionUnusedToUsedAtomically(ticketId, checkedInAt);
    if (updated != 1) {
      return false;
    }
    checkInRepo.saveAndFlush(
        new TicketCheckInJpaEntity(ticketId, performanceId, gateOperatorId, checkedInAt));
    return true;
  }

  @Override
  public int blockUnusedTicketsByBooking(UUID bookingId, Instant now) {
    return ticketRepo.blockUnusedByBooking(bookingId, now);
  }

  @Override
  public int blockActiveEntitlementsByPerformance(UUID performanceId, String reason, Instant now) {
    return entitlementRepo.blockActiveByPerformance(performanceId, reason, now);
  }

  @Override
  public int blockUnusedTicketsByPerformance(UUID performanceId, Instant now) {
    return ticketRepo.blockUnusedByPerformance(performanceId, now);
  }

  @Override
  public boolean recordInboxOnce(
      UUID messageId, String producer, UUID operationId, String messageType, Instant now) {
    return inboxRepo.insertIgnore(messageId, producer, operationId, messageType, now) > 0;
  }

  @Override
  public void enqueueOutbox(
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
      Instant now) {
    if ("KAFKA".equalsIgnoreCase(destinationType)) {
      long seq = kafkaCursorRepo.allocateNextSequence(partitionOrGroupKey, now);
      String topic =
          (topicOrQueue == null || topicOrQueue.isBlank())
              ? "ticketing.entitlement.events.v1"
              : topicOrQueue;
      kafkaOutboxRepo.saveAndFlush(
          new TicketingKafkaOutboxJpaEntity(
              id,
              aggregateType,
              aggregateId,
              aggregateVersion,
              eventType,
              topic,
              partitionOrGroupKey,
              seq,
              operationId,
              operationId,
              payloadJson,
              now));
      return;
    }
    long seq = sqsCursorRepo.allocateNextSequence(partitionOrGroupKey, now);
    outboxRepo.saveAndFlush(
        new TicketingOutboxJpaEntity(
            id,
            aggregateType,
            aggregateId,
            aggregateVersion,
            eventType,
            destinationType,
            topicOrQueue,
            partitionOrGroupKey,
            seq,
            operationId,
            payloadJson,
            now));
  }

  private PerformanceGate toGateDomain(PerformanceGateJpaEntity e) {
    return new PerformanceGate(
        e.getPerformanceId(),
        GateStatus.valueOf(e.getGateStatus()),
        e.getCheckInOpensAt(),
        e.getCheckInClosesAt(),
        e.isCancellationEnabled(),
        e.getCancellationDeadline(),
        e.getVersion(),
        e.getUpdatedAt());
  }

  private BookingEntitlement toEntitlementDomain(BookingEntitlementJpaEntity e) {
    return new BookingEntitlement(
        e.getBookingId(),
        e.getPerformanceId(),
        e.getCustomerId(),
        e.getExpectedQuantity(),
        EntitlementStatus.valueOf(e.getEntitlementStatus()),
        AvailabilityStatus.valueOf(e.getAvailabilityStatus()),
        e.getAvailableVerifiedAt(),
        e.getBlockedReason(),
        e.getVersion(),
        e.getCreatedAt(),
        e.getUpdatedAt());
  }

  private Ticket toTicketDomain(TicketJpaEntity e) {
    return new Ticket(
        e.getId(),
        e.getBookingId(),
        e.getPerformanceId(),
        e.getCategoryId(),
        e.getCustomerId(),
        e.getLineIndex(),
        e.getOrdinal(),
        TicketStatus.valueOf(e.getStatus()),
        e.getCredentialVersion(),
        e.getCredentialKeyId(),
        e.getCredentialJws(),
        e.getIssuedAt(),
        e.getUpdatedAt());
  }
}
