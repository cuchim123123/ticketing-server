package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "ticket_check_ins")
public class TicketCheckInJpaEntity {
  @Id
  @Column(name = "ticket_id", nullable = false)
  private UUID ticketId;

  @Column(name = "performance_id", nullable = false)
  private UUID performanceId;

  @Column(name = "gate_operator_id", nullable = false)
  private UUID gateOperatorId;

  @Column(name = "checked_in_at", nullable = false)
  private Instant checkedInAt;

  protected TicketCheckInJpaEntity() {}

  public TicketCheckInJpaEntity(
      UUID ticketId, UUID performanceId, UUID gateOperatorId, Instant checkedInAt) {
    this.ticketId = ticketId;
    this.performanceId = performanceId;
    this.gateOperatorId = gateOperatorId;
    this.checkedInAt = checkedInAt;
  }

  public UUID getTicketId() {
    return ticketId;
  }
}
