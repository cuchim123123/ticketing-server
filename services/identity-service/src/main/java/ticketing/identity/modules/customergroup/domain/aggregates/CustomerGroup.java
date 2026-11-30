package ticketing.identity.modules.customergroup.domain.aggregates;

import java.time.Instant;
import java.util.Objects;
import ticketing.identity.modules.customergroup.domain.exceptions.CustomerGroupDomainException;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupId;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupName;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupStatus;

public final class CustomerGroup {
  private static final int MAX_DESCRIPTION_LENGTH = 500;

  private final GroupId id;
  private GroupName name;
  private String description;
  private GroupStatus status;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;

  private CustomerGroup(
      GroupId id,
      GroupName name,
      String description,
      GroupStatus status,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.id = Objects.requireNonNull(id, "id must not be null");
    this.name = Objects.requireNonNull(name, "name must not be null");
    this.description = normalizeDescription(description);
    this.status = Objects.requireNonNull(status, "status must not be null");
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt must not be null");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt must not be null");
  }

  public static CustomerGroup create(GroupId id, GroupName name, String description, Instant now) {
    return new CustomerGroup(id, name, description, GroupStatus.ACTIVE, 0L, now, now);
  }

  public static CustomerGroup reconstitute(
      GroupId id,
      GroupName name,
      String description,
      GroupStatus status,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    return new CustomerGroup(id, name, description, status, version, createdAt, updatedAt);
  }

  public void update(GroupName newName, String newDescription, GroupStatus newStatus, Instant now) {
    if (newName != null) {
      this.name = newName;
    }
    if (newDescription != null) {
      this.description = normalizeDescription(newDescription);
    }
    if (newStatus != null) {
      this.status = newStatus;
    }
    this.updatedAt = Objects.requireNonNull(now, "now must not be null");
  }

  public void ensureActive() {
    if (status != GroupStatus.ACTIVE) {
      throw new CustomerGroupDomainException("Cannot modify memberships of an archived group");
    }
  }

  private static String normalizeDescription(String value) {
    String clean = value == null ? "" : value.trim();
    if (clean.length() > MAX_DESCRIPTION_LENGTH) {
      throw new CustomerGroupDomainException("Group description must not exceed 500 characters");
    }
    return clean;
  }

  public GroupId id() {
    return id;
  }

  public GroupName name() {
    return name;
  }

  public String description() {
    return description;
  }

  public GroupStatus status() {
    return status;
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
