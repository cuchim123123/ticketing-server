package ticketing.inventoryreservation.modules.inventory.application.models;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Authoritative Catalog-owned performance temporal cutoffs persisted per performance. */
public record PerformanceCutoffRecord(
    UUID performanceId, Instant lastSellableAt, Instant checkInClosesAt) {
  public PerformanceCutoffRecord {
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(lastSellableAt, "lastSellableAt required");
    Objects.requireNonNull(checkInClosesAt, "checkInClosesAt required");
  }
}
