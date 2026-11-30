package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.JoinTable;
import jakarta.persistence.ManyToMany;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

@Entity
@Table(name = "users")
public class UserJpaEntity {
  @Id
  @Column(name = "id", nullable = false, updatable = false)
  private UUID id;

  @Column(name = "normalized_email", nullable = false, unique = true, length = 320)
  private String normalizedEmail;

  @Column(name = "display_name", nullable = false, length = 120)
  private String displayName;

  @Column(name = "status", nullable = false, length = 32)
  private String status;

  @Column(name = "eligibility_version", nullable = false)
  private long eligibilityVersion;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "created_at", nullable = false, updatable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  @ManyToMany(fetch = FetchType.EAGER)
  @JoinTable(
      name = "user_roles",
      joinColumns = @JoinColumn(name = "user_id"),
      inverseJoinColumns = @JoinColumn(name = "role_id"))
  private Set<RoleJpaEntity> roles = new HashSet<>();

  protected UserJpaEntity() {}

  public UserJpaEntity(
      UUID id,
      String normalizedEmail,
      String displayName,
      String status,
      long eligibilityVersion,
      long version,
      Instant createdAt,
      Instant updatedAt,
      Set<RoleJpaEntity> roles) {
    this.id = id;
    this.normalizedEmail = normalizedEmail;
    this.displayName = displayName;
    this.status = status;
    this.eligibilityVersion = eligibilityVersion;
    this.version = version;
    this.createdAt = createdAt;
    this.updatedAt = updatedAt;
    this.roles = new HashSet<>(roles);
  }

  public UUID getId() {
    return id;
  }

  public String getNormalizedEmail() {
    return normalizedEmail;
  }

  public String getDisplayName() {
    return displayName;
  }

  public void setDisplayName(String displayName) {
    this.displayName = displayName;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public long getEligibilityVersion() {
    return eligibilityVersion;
  }

  public void setEligibilityVersion(long eligibilityVersion) {
    this.eligibilityVersion = eligibilityVersion;
  }

  public long getVersion() {
    return version;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }

  public Instant getUpdatedAt() {
    return updatedAt;
  }

  public void setUpdatedAt(Instant updatedAt) {
    this.updatedAt = updatedAt;
  }

  public Set<RoleJpaEntity> getRoles() {
    return Set.copyOf(roles);
  }

  public void replaceRoles(Set<RoleJpaEntity> updatedRoles) {
    this.roles = new HashSet<>(updatedRoles);
  }
}
