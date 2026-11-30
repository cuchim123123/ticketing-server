package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "inbox_events")
public class TicketingInboxJpaEntity {
  @Id
  @Column(name = "message_id", nullable = false)
  private UUID messageId;

  @Column(name = "producer", nullable = false, length = 64)
  private String producer;

  @Column(name = "operation_id", nullable = false)
  private UUID operationId;

  @Column(name = "message_type", nullable = false, length = 128)
  private String messageType;

  @Column(name = "processed_at", nullable = false)
  private Instant processedAt;

  protected TicketingInboxJpaEntity() {}

  public TicketingInboxJpaEntity(
      UUID messageId, String producer, UUID operationId, String messageType, Instant processedAt) {
    this.messageId = messageId;
    this.producer = producer;
    this.operationId = operationId;
    this.messageType = messageType;
    this.processedAt = processedAt;
  }

  public UUID getMessageId() {
    return messageId;
  }
}
