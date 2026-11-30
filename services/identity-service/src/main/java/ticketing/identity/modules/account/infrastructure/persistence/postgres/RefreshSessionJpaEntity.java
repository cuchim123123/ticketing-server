package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "refresh_sessions")
public class RefreshSessionJpaEntity {
  @Id
  @Column(name = "id", nullable = false, updatable = false)
  private UUID id;

  @Column(name = "user_id", nullable = false, updatable = false)
  private UUID userId;

  @Column(name = "session_family_id", nullable = false, updatable = false)
  private UUID sessionFamilyId;

  @Column(name = "replaced_by_session_id")
  private UUID replacedBySessionId;

  @Column(name = "token_hash", nullable = false, unique = true, length = 128)
  private String tokenHash;

  @Column(name = "expires_at", nullable = false)
  private Instant expiresAt;

  @Column(name = "revoked_at")
  private Instant revokedAt;

  @Column(name = "created_at", nullable = false, updatable = false)
  private Instant createdAt;

  protected RefreshSessionJpaEntity() {}

  public RefreshSessionJpaEntity(
      UUID id,
      UUID userId,
      UUID sessionFamilyId,
      String tokenHash,
      Instant expiresAt,
      Instant createdAt) {
    this.id = id;
    this.userId = userId;
    this.sessionFamilyId = sessionFamilyId;
    this.tokenHash = tokenHash;
    this.expiresAt = expiresAt;
    this.createdAt = createdAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getUserId() {
    return userId;
  }

  public UUID getSessionFamilyId() {
    return sessionFamilyId;
  }

  public UUID getReplacedBySessionId() {
    return replacedBySessionId;
  }

  public String getTokenHash() {
    return tokenHash;
  }

  public Instant getExpiresAt() {
    return expiresAt;
  }

  public Instant getRevokedAt() {
    return revokedAt;
  }
}
