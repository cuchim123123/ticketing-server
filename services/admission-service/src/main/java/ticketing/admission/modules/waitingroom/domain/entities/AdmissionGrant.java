package ticketing.admission.modules.waitingroom.domain.entities;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.domain.exceptions.AdmissionDomainException;
import ticketing.admission.modules.waitingroom.domain.valueobjects.GrantStatus;

public final class AdmissionGrant {
  private final UUID id;
  private final UUID campaignId;
  private final UUID customerId;
  private final UUID queueEntryId;
  private GrantStatus status;
  private final Instant issuedAt;
  private final Instant expiresAt;
  private final long version;

  public AdmissionGrant(
      UUID id,
      UUID campaignId,
      UUID customerId,
      UUID queueEntryId,
      GrantStatus status,
      Instant issuedAt,
      Instant expiresAt,
      long version) {
    this.id = Objects.requireNonNull(id, "id required");
    this.campaignId = Objects.requireNonNull(campaignId, "campaignId required");
    this.customerId = Objects.requireNonNull(customerId, "customerId required");
    this.queueEntryId = Objects.requireNonNull(queueEntryId, "queueEntryId required");
    this.status = Objects.requireNonNull(status, "status required");
    this.issuedAt = Objects.requireNonNull(issuedAt, "issuedAt required");
    this.expiresAt = Objects.requireNonNull(expiresAt, "expiresAt required");
    this.version = version;
  }

  public void assertBindable(UUID actorCustomerId, Instant now) {
    if (!customerId.equals(actorCustomerId)) {
      throw new AdmissionDomainException("FORBIDDEN_GRANT", "Grant does not belong to customer");
    }
    if (status != GrantStatus.ISSUED) {
      throw new AdmissionDomainException("GRANT_NOT_ACTIVE", "Grant is not active: " + status);
    }
    if (!now.isBefore(expiresAt)) {
      throw new AdmissionDomainException("GRANT_EXPIRED", "Admission permit has expired");
    }
  }

  public void markConsumed() {
    this.status = GrantStatus.CONSUMED;
  }

  public void markExpired() {
    this.status = GrantStatus.EXPIRED;
  }

  public void markRevoked() {
    this.status = GrantStatus.REVOKED;
  }

  public UUID id() {
    return id;
  }

  public UUID campaignId() {
    return campaignId;
  }

  public UUID customerId() {
    return customerId;
  }

  public UUID queueEntryId() {
    return queueEntryId;
  }

  public GrantStatus status() {
    return status;
  }

  public Instant issuedAt() {
    return issuedAt;
  }

  public Instant expiresAt() {
    return expiresAt;
  }

  public long version() {
    return version;
  }
}
