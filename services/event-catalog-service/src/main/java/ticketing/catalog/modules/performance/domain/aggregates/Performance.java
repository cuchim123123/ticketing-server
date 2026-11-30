package ticketing.catalog.modules.performance.domain.aggregates;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import ticketing.catalog.modules.performance.domain.entities.TicketCategory;
import ticketing.catalog.modules.performance.domain.exceptions.PerformanceDomainException;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogEventId;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogVenueId;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryCode;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryId;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryStatus;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformancePolicy;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceStatus;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceWindow;

public final class Performance {
  private final PerformanceId id;
  private final CatalogEventId eventId;
  private CatalogVenueId venueId;
  private PerformanceWindow window;
  private PerformancePolicy policy;
  private final PerformanceStatus status;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;
  private final List<TicketCategory> categories;

  private Performance(
      PerformanceId id,
      CatalogEventId eventId,
      CatalogVenueId venueId,
      PerformanceWindow window,
      PerformancePolicy policy,
      PerformanceStatus status,
      long version,
      Instant createdAt,
      Instant updatedAt,
      List<TicketCategory> categories) {
    this.id = Objects.requireNonNull(id, "id must not be null");
    this.eventId = Objects.requireNonNull(eventId, "eventId must not be null");
    this.venueId = Objects.requireNonNull(venueId, "venueId must not be null");
    this.window = Objects.requireNonNull(window, "window must not be null");
    this.policy = Objects.requireNonNull(policy, "policy must not be null");
    this.status = Objects.requireNonNull(status, "status must not be null");
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt must not be null");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt must not be null");
    this.categories = new ArrayList<>(Objects.requireNonNull(categories, "categories required"));
  }

  public static Performance createDraft(
      PerformanceId id,
      CatalogEventId eventId,
      CatalogVenueId venueId,
      PerformanceWindow window,
      PerformancePolicy policy,
      Instant now) {
    return new Performance(
        id, eventId, venueId, window, policy, PerformanceStatus.DRAFT, 0L, now, now, List.of());
  }

  public static Performance reconstitute(
      PerformanceId id,
      CatalogEventId eventId,
      CatalogVenueId venueId,
      PerformanceWindow window,
      PerformancePolicy policy,
      PerformanceStatus status,
      long version,
      Instant createdAt,
      Instant updatedAt,
      List<TicketCategory> categories) {
    return new Performance(
        id, eventId, venueId, window, policy, status, version, createdAt, updatedAt, categories);
  }

  public void amendDraft(
      CatalogVenueId newVenueId,
      PerformanceWindow newWindow,
      PerformancePolicy newPolicy,
      Instant now) {
    requireDraft();
    if (newVenueId != null) {
      this.venueId = newVenueId;
    }
    if (newWindow != null) {
      this.window = newWindow;
    }
    if (newPolicy != null) {
      this.policy = newPolicy;
    }
    this.updatedAt = Objects.requireNonNull(now, "now must not be null");
  }

  public TicketCategory configureCategory(
      CategoryId categoryId, CategoryCode code, String name, int configuredCapacity, Instant now) {
    requireDraft();
    boolean duplicateCode = categories.stream().anyMatch(existing -> existing.code().equals(code));
    if (duplicateCode) {
      throw new PerformanceDomainException(
          "Ticket category code already exists in performance: " + code.value());
    }
    TicketCategory created =
        TicketCategory.createActive(categoryId, code, name, configuredCapacity, now);
    categories.add(created);
    this.updatedAt = Objects.requireNonNull(now, "now must not be null");
    return created;
  }

  public TicketCategory amendCategoryDraft(
      CategoryId categoryId,
      String newName,
      Integer newConfiguredCapacity,
      CategoryStatus newStatus,
      Instant now) {
    requireDraft();
    TicketCategory target =
        categories.stream()
            .filter(c -> c.id().equals(categoryId))
            .findFirst()
            .orElseThrow(
                () ->
                    new PerformanceDomainException(
                        "Ticket category not found in performance: " + categoryId.value()));
    target.amendDraft(newName, newConfiguredCapacity, newStatus, now);
    this.updatedAt = Objects.requireNonNull(now, "now must not be null");
    return target;
  }

  private void requireDraft() {
    if (status != PerformanceStatus.DRAFT) {
      throw new PerformanceDomainException(
          "Only DRAFT performances can be amended directly; current status is " + status);
    }
  }

  public PerformanceId id() {
    return id;
  }

  public CatalogEventId eventId() {
    return eventId;
  }

  public CatalogVenueId venueId() {
    return venueId;
  }

  public PerformanceWindow window() {
    return window;
  }

  public PerformancePolicy policy() {
    return policy;
  }

  public PerformanceStatus status() {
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

  public List<TicketCategory> categories() {
    return List.copyOf(categories);
  }
}
