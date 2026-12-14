package ticketing.identity.modules.account.domain.aggregates;

import java.time.Instant;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;
import ticketing.identity.modules.account.domain.exceptions.IdentityDomainException;
import ticketing.identity.modules.account.domain.valueobjects.DisplayName;
import ticketing.identity.modules.account.domain.valueobjects.Email;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;
import ticketing.identity.modules.account.domain.valueobjects.UserId;
import ticketing.identity.modules.account.domain.valueobjects.UserStatus;

public final class User {
  private final UserId id;
  private final Email email;
  private DisplayName displayName;
  private UserStatus status;
  private final Set<RoleCode> roles;
  private long eligibilityVersion;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;

  private User(
      UserId id,
      Email email,
      DisplayName displayName,
      UserStatus status,
      Set<RoleCode> roles,
      long eligibilityVersion,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.id = Objects.requireNonNull(id, "id must not be null");
    this.email = Objects.requireNonNull(email, "email must not be null");
    this.displayName = Objects.requireNonNull(displayName, "displayName must not be null");
    this.status = Objects.requireNonNull(status, "status must not be null");
    if (roles == null || roles.isEmpty()) {
      throw new IdentityDomainException("User must hold at least one role");
    }
    this.roles = EnumSet.copyOf(roles);
    if (eligibilityVersion < 1) {
      throw new IdentityDomainException("eligibilityVersion must be >= 1");
    }
    this.eligibilityVersion = eligibilityVersion;
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt must not be null");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt must not be null");
  }

  public static User register(UserId id, Email email, DisplayName displayName, Instant now) {
    return new User(
        id, email, displayName, UserStatus.ACTIVE, Set.of(RoleCode.CUSTOMER), 1L, 0L, now, now);
  }

  public static User reconstitute(
      UserId id,
      Email email,
      DisplayName displayName,
      UserStatus status,
      Set<RoleCode> roles,
      long eligibilityVersion,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    return new User(
        id, email, displayName, status, roles, eligibilityVersion, version, createdAt, updatedAt);
  }

  public void updateDisplayName(DisplayName newDisplayName, Instant now) {
    this.displayName = Objects.requireNonNull(newDisplayName, "newDisplayName must not be null");
    this.updatedAt = Objects.requireNonNull(now, "now must not be null");
  }

  public boolean assignRole(RoleCode role, Instant now) {
    Objects.requireNonNull(role, "role must not be null");
    Objects.requireNonNull(now, "now must not be null");
    if (roles.add(role)) {
      eligibilityVersion++;
      updatedAt = now;
      return true;
    }
    return false;
  }

  public boolean removeRole(RoleCode role, Instant now) {
    Objects.requireNonNull(role, "role must not be null");
    Objects.requireNonNull(now, "now must not be null");
    if (!roles.contains(role)) {
      return false;
    }
    if (roles.size() == 1) {
      throw new IdentityDomainException("Cannot remove the last remaining role from a user");
    }
    roles.remove(role);
    eligibilityVersion++;
    updatedAt = now;
    return true;
  }

  public boolean suspend(Instant now) {
    Objects.requireNonNull(now, "now must not be null");
    if (status == UserStatus.SUSPENDED) {
      return false;
    }
    this.status = UserStatus.SUSPENDED;
    this.eligibilityVersion++;
    this.updatedAt = now;
    return true;
  }

  public void ensureActive() {
    if (status != UserStatus.ACTIVE) {
      throw new IdentityDomainException("User account is not active");
    }
  }

  public UserId id() {
    return id;
  }

  public Email email() {
    return email;
  }

  public DisplayName displayName() {
    return displayName;
  }

  public UserStatus status() {
    return status;
  }

  public Set<RoleCode> roles() {
    return Set.copyOf(roles);
  }

  public long eligibilityVersion() {
    return eligibilityVersion;
  }

  public long version() {
    return version;
  }

  public Instant createdAt() {
    return createdAt;
  }

  public Instant updatedAt() {
    return updatedAt;
  }
}
