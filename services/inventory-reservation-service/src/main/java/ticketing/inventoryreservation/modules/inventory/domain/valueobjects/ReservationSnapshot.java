package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public record ReservationSnapshot(
    UUID reservationId,
    String operationId,
    String idempotencyKey,
    String canonicalFingerprint,
    UUID campaignId,
    UUID performanceId,
    UUID customerId,
    int laneId,
    long epoch,
    long sequence,
    ReservationStatus status,
    Instant acceptedAt,
    Instant checkoutDeadline,
    List<ReservationLine> lines,
    String permitBindingKey) {
  public ReservationSnapshot {
    Objects.requireNonNull(reservationId, "reservationId required");
    Objects.requireNonNull(operationId, "operationId required");
    Objects.requireNonNull(idempotencyKey, "idempotencyKey required");
    Objects.requireNonNull(canonicalFingerprint, "canonicalFingerprint required");
    Objects.requireNonNull(campaignId, "campaignId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(customerId, "customerId required");
    Objects.requireNonNull(status, "status required");
    Objects.requireNonNull(acceptedAt, "acceptedAt required");
    Objects.requireNonNull(checkoutDeadline, "checkoutDeadline required");
    lines = List.copyOf(Objects.requireNonNull(lines, "lines required"));
  }

  public ReservationSnapshot(
      UUID reservationId,
      String operationId,
      String idempotencyKey,
      String canonicalFingerprint,
      UUID campaignId,
      UUID performanceId,
      UUID customerId,
      int laneId,
      long epoch,
      long sequence,
      ReservationStatus status,
      Instant acceptedAt,
      Instant checkoutDeadline,
      List<ReservationLine> lines) {
    this(
        reservationId,
        operationId,
        idempotencyKey,
        canonicalFingerprint,
        campaignId,
        performanceId,
        customerId,
        laneId,
        epoch,
        sequence,
        status,
        acceptedAt,
        checkoutDeadline,
        lines,
        null);
  }
}
