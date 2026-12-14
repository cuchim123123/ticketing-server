package ticketing.admission.modules.waitingroom.domain.entities;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.domain.valueobjects.BindingStatus;

public final class GrantBinding {
  private final UUID id;
  private final UUID grantId;
  private final UUID performanceId;
  private final int laneId;
  private final long bindingGeneration;
  private BindingStatus status;
  private String signedEvidence;
  private boolean revokePending;
  private final Instant createdAt;
  private Instant updatedAt;
  private final long version;

  public GrantBinding(
      UUID id,
      UUID grantId,
      UUID performanceId,
      int laneId,
      long bindingGeneration,
      BindingStatus status,
      String signedEvidence,
      Instant createdAt,
      Instant updatedAt,
      long version) {
    this(
        id,
        grantId,
        performanceId,
        laneId,
        bindingGeneration,
        status,
        signedEvidence,
        false,
        createdAt,
        updatedAt,
        version);
  }

  public GrantBinding(
      UUID id,
      UUID grantId,
      UUID performanceId,
      int laneId,
      long bindingGeneration,
      BindingStatus status,
      String signedEvidence,
      boolean revokePending,
      Instant createdAt,
      Instant updatedAt,
      long version) {
    this.id = Objects.requireNonNull(id, "id required");
    this.grantId = Objects.requireNonNull(grantId, "grantId required");
    this.performanceId = Objects.requireNonNull(performanceId, "performanceId required");
    this.laneId = laneId;
    this.bindingGeneration = bindingGeneration;
    this.status = Objects.requireNonNull(status, "status required");
    this.signedEvidence = signedEvidence;
    this.revokePending = revokePending;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt required");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt required");
    this.version = version;
  }

  public void markActive(String evidence, Instant now) {
    this.status = BindingStatus.ACTIVE;
    this.signedEvidence = evidence;
    this.updatedAt = now;
  }

  public void markRevoking(Instant now) {
    this.status = BindingStatus.REVOKING;
    this.updatedAt = now;
  }

  public void markRevoked(Instant now) {
    this.status = BindingStatus.REVOKED;
    this.revokePending = false;
    this.updatedAt = now;
  }

  public void markRevokedPendingRemote(Instant now) {
    this.status = BindingStatus.REVOKED;
    this.revokePending = true;
    this.updatedAt = now;
  }

  public void clearRevokePending(Instant now) {
    this.revokePending = false;
    this.updatedAt = now;
  }

  public boolean revokePending() {
    return revokePending;
  }

  public void markConsumed(Instant now) {
    this.status = BindingStatus.CONSUMED;
    this.updatedAt = now;
  }

  public String laneBindingKey() {
    return grantId + ":gen:" + bindingGeneration;
  }

  public UUID id() {
    return id;
  }

  public UUID grantId() {
    return grantId;
  }

  public UUID performanceId() {
    return performanceId;
  }

  public int laneId() {
    return laneId;
  }

  public long bindingGeneration() {
    return bindingGeneration;
  }

  public BindingStatus status() {
    return status;
  }

  public String signedEvidence() {
    return signedEvidence;
  }

  public Instant createdAt() {
    return createdAt;
  }

  public Instant updatedAt() {
    return updatedAt;
  }

  public long version() {
    return version;
  }
}
