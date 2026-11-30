package ticketing.catalog.modules.performance.domain.entities;

import java.time.Instant;
import java.util.Objects;
import ticketing.catalog.modules.performance.domain.exceptions.PerformanceDomainException;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryCode;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryId;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryStatus;

public final class TicketCategory {
  private final CategoryId id;
  private final CategoryCode code;
  private String name;
  private int configuredCapacity;
  private CategoryStatus status;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;

  private TicketCategory(
      CategoryId id,
      CategoryCode code,
      String name,
      int configuredCapacity,
      CategoryStatus status,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.id = Objects.requireNonNull(id, "id must not be null");
    this.code = Objects.requireNonNull(code, "code must not be null");
    this.name = requireName(name);
    this.configuredCapacity = requirePositiveCapacity(configuredCapacity);
    this.status = Objects.requireNonNull(status, "status must not be null");
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt must not be null");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt must not be null");
  }

  public static TicketCategory createActive(
      CategoryId id, CategoryCode code, String name, int configuredCapacity, Instant now) {
    return new TicketCategory(
        id, code, name, configuredCapacity, CategoryStatus.ACTIVE, 0L, now, now);
  }

  public static TicketCategory reconstitute(
      CategoryId id,
      CategoryCode code,
      String name,
      int configuredCapacity,
      CategoryStatus status,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    return new TicketCategory(
        id, code, name, configuredCapacity, status, version, createdAt, updatedAt);
  }

  public void amendDraft(
      String newName, Integer newConfiguredCapacity, CategoryStatus newStatus, Instant now) {
    if (newName != null) {
      this.name = requireName(newName);
    }
    if (newConfiguredCapacity != null) {
      this.configuredCapacity = requirePositiveCapacity(newConfiguredCapacity);
    }
    if (newStatus != null) {
      this.status = newStatus;
    }
    this.updatedAt = Objects.requireNonNull(now, "now must not be null");
  }

  private static String requireName(String raw) {
    if (raw == null || raw.trim().isEmpty() || raw.trim().length() > 160) {
      throw new PerformanceDomainException("Category name must be between 1 and 160 characters");
    }
    return raw.trim();
  }

  private static int requirePositiveCapacity(int capacity) {
    if (capacity <= 0) {
      throw new PerformanceDomainException("Configured capacity must be strictly positive");
    }
    return capacity;
  }

  public CategoryId id() {
    return id;
  }

  public CategoryCode code() {
    return code;
  }

  public String name() {
    return name;
  }

  public int configuredCapacity() {
    return configuredCapacity;
  }

  public CategoryStatus status() {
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
