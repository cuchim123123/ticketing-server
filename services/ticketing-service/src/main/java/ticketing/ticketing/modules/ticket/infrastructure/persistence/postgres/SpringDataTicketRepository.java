package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataTicketRepository extends JpaRepository<TicketJpaEntity, UUID> {
  List<TicketJpaEntity> findByBookingIdOrderByLineIndexAscOrdinalAsc(UUID bookingId);

  List<TicketJpaEntity> findByCustomerIdOrderByIssuedAtDesc(UUID customerId);

  @Modifying(clearAutomatically = true, flushAutomatically = true)
  @Query(
      "UPDATE TicketJpaEntity t SET t.status = 'USED', t.updatedAt = :now "
          + "WHERE t.id = :ticketId AND t.status = 'UNUSED'")
  int transitionUnusedToUsedAtomically(@Param("ticketId") UUID ticketId, @Param("now") Instant now);
}
