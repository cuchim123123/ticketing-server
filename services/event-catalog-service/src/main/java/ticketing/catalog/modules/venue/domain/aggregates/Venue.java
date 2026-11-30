package ticketing.catalog.modules.venue.domain.aggregates;

import java.time.Instant;
import java.util.Objects;
import ticketing.catalog.modules.venue.domain.exceptions.VenueDomainException;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueId;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueStatus;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueTimezone;

public final class Venue {
  private final VenueId id;
  private String name;
  private String address;
  private VenueTimezone timezone;
  private VenueStatus status;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;

  private Venue(
      VenueId id,
      String name,
      String address,
      VenueTimezone timezone,
      VenueStatus status,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.id = Objects.requireNonNull(id, "id must not be null");
    this.name = requireBounded(name, "Venue name", 200);
    this.address = requireBounded(address, "Venue address", 400);
    this.timezone = Objects.requireNonNull(timezone, "timezone must not be null");
    this.status = Objects.requireNonNull(status, "status must not be null");
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt must not be null");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt must not be null");
  }

  public static Venue create(
      VenueId id, String name, String address, VenueTimezone timezone, Instant now) {
    return new Venue(id, name, address, timezone, VenueStatus.ACTIVE, 0L, now, now);
  }

  public static Venue reconstitute(
      VenueId id,
      String name,
      String address,
      VenueTimezone timezone,
      VenueStatus status,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    return new Venue(id, name, address, timezone, status, version, createdAt, updatedAt);
  }

  public void update(
      String newName,
      String newAddress,
      VenueTimezone newTimezone,
      VenueStatus newStatus,
      Instant now) {
    if (newName != null) {
      this.name = requireBounded(newName, "Venue name", 200);
    }
    if (newAddress != null) {
      this.address = requireBounded(newAddress, "Venue address", 400);
    }
    if (newTimezone != null) {
      this.timezone = newTimezone;
    }
    if (newStatus != null) {
      this.status = newStatus;
    }
    this.updatedAt = Objects.requireNonNull(now, "now must not be null");
  }

  private static String requireBounded(String raw, String field, int max) {
    if (raw == null || raw.trim().isEmpty() || raw.trim().length() > max) {
      throw new VenueDomainException(field + " must be between 1 and " + max + " characters");
    }
    return raw.trim();
  }

  public VenueId id() {
    return id;
  }

  public String name() {
    return name;
  }

  public String address() {
    return address;
  }

  public VenueTimezone timezone() {
    return timezone;
  }

  public VenueStatus status() {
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
