package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "tickets")
public class TicketJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "booking_id", nullable = false)
  private UUID bookingId;

  @Column(name = "performance_id", nullable = false)
  private UUID performanceId;

  @Column(name = "category_id", nullable = false)
  private UUID categoryId;

  @Column(name = "customer_id", nullable = false)
  private UUID customerId;

  @Column(name = "line_index", nullable = false)
  private int lineIndex;

  @Column(name = "ordinal", nullable = false)
  private int ordinal;

  @Column(name = "status", nullable = false, length = 16)
  private String status;

  @Column(name = "credential_version", nullable = false)
  private int credentialVersion;

  @Column(name = "credential_key_id", nullable = false, length = 64)
  private String credentialKeyId;

  @Column(name = "credential_jws", nullable = false, columnDefinition = "TEXT")
  private String credentialJws;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "issued_at", nullable = false)
  private Instant issuedAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected TicketJpaEntity() {}

  public TicketJpaEntity(
      UUID id,
      UUID bookingId,
      UUID performanceId,
      UUID categoryId,
      UUID customerId,
      int lineIndex,
      int ordinal,
      String status,
      int credentialVersion,
      String credentialKeyId,
      String credentialJws,
      Instant issuedAt,
      Instant updatedAt) {
    this.id = id;
    this.bookingId = bookingId;
    this.performanceId = performanceId;
    this.categoryId = categoryId;
    this.customerId = customerId;
    this.lineIndex = lineIndex;
    this.ordinal = ordinal;
    this.status = status;
    this.credentialVersion = credentialVersion;
    this.credentialKeyId = credentialKeyId;
    this.credentialJws = credentialJws;
    this.issuedAt = issuedAt;
    this.updatedAt = updatedAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getBookingId() {
    return bookingId;
  }

  public UUID getPerformanceId() {
    return performanceId;
  }

  public UUID getCategoryId() {
    return categoryId;
  }

  public UUID getCustomerId() {
    return customerId;
  }

  public int getLineIndex() {
    return lineIndex;
  }

  public int getOrdinal() {
    return ordinal;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public int getCredentialVersion() {
    return credentialVersion;
  }

  public String getCredentialKeyId() {
    return credentialKeyId;
  }

  public String getCredentialJws() {
    return credentialJws;
  }

  public long getVersion() {
    return version;
  }

  public Instant getIssuedAt() {
    return issuedAt;
  }

  public Instant getUpdatedAt() {
    return updatedAt;
  }

  public void setUpdatedAt(Instant updatedAt) {
    this.updatedAt = updatedAt;
  }
}
