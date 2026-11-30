package ticketing.catalog.modules.event.domain.aggregates;

import java.time.Instant;
import java.util.Objects;
import ticketing.catalog.modules.event.domain.exceptions.EventDomainException;
import ticketing.catalog.modules.event.domain.valueobjects.EventId;
import ticketing.catalog.modules.event.domain.valueobjects.EventSlug;
import ticketing.catalog.modules.event.domain.valueobjects.EventStatus;

public final class Event {
  private final EventId id;
  private EventSlug slug;
  private String title;
  private String description;
  private EventStatus status;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;

  private Event(
      EventId id,
      EventSlug slug,
      String title,
      String description,
      EventStatus status,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.id = Objects.requireNonNull(id, "id must not be null");
    this.slug = Objects.requireNonNull(slug, "slug must not be null");
    this.title = requireTitle(title);
    this.description = description == null ? "" : description.trim();
    this.status = Objects.requireNonNull(status, "status must not be null");
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt must not be null");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt must not be null");
  }

  public static Event createDraft(
      EventId id, EventSlug slug, String title, String description, Instant now) {
    return new Event(id, slug, title, description, EventStatus.DRAFT, 0L, now, now);
  }

  public static Event reconstitute(
      EventId id,
      EventSlug slug,
      String title,
      String description,
      EventStatus status,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    return new Event(id, slug, title, description, status, version, createdAt, updatedAt);
  }

  public void update(
      EventSlug newSlug,
      String newTitle,
      String newDescription,
      EventStatus newStatus,
      Instant now) {
    if (newSlug != null) {
      this.slug = newSlug;
    }
    if (newTitle != null) {
      this.title = requireTitle(newTitle);
    }
    if (newDescription != null) {
      this.description = newDescription.trim();
    }
    if (newStatus != null) {
      this.status = newStatus;
    }
    this.updatedAt = Objects.requireNonNull(now, "now must not be null");
  }

  private static String requireTitle(String raw) {
    if (raw == null || raw.trim().isEmpty() || raw.trim().length() > 200) {
      throw new EventDomainException("Event title must be between 1 and 200 characters");
    }
    return raw.trim();
  }

  public EventId id() {
    return id;
  }

  public EventSlug slug() {
    return slug;
  }

  public String title() {
    return title;
  }

  public String description() {
    return description;
  }

  public EventStatus status() {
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
