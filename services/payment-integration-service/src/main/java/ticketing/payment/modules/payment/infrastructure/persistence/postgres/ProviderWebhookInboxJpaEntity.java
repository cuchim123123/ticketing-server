package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "provider_webhook_inbox")
public class ProviderWebhookInboxJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "provider_code", nullable = false, length = 32)
  private String providerCode;

  @Column(name = "provider_event_id", nullable = false, length = 160)
  private String providerEventId;

  @Column(name = "signature_verified", nullable = false)
  private boolean signatureVerified;

  @Column(name = "payload_json", nullable = false)
  private String payloadJson;

  @Column(name = "received_at", nullable = false)
  private Instant receivedAt;

  @Column(name = "processed_at")
  private Instant processedAt;

  protected ProviderWebhookInboxJpaEntity() {}

  public ProviderWebhookInboxJpaEntity(
      UUID id,
      String providerCode,
      String providerEventId,
      boolean signatureVerified,
      String payloadJson,
      Instant receivedAt,
      Instant processedAt) {
    this.id = id;
    this.providerCode = providerCode;
    this.providerEventId = providerEventId;
    this.signatureVerified = signatureVerified;
    this.payloadJson = payloadJson;
    this.receivedAt = receivedAt;
    this.processedAt = processedAt;
  }

  public UUID getId() {
    return id;
  }
}
