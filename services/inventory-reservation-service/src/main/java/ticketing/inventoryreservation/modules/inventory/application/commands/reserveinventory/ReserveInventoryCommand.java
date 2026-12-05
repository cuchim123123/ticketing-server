package ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.AuthenticatedCaller;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;

public record ReserveInventoryCommand(
    UUID customerId,
    UUID campaignId,
    UUID performanceId,
    String idempotencyKey,
    List<RequestedItem> items,
    Instant authLeaseExpiresAt,
    String permitBindingKey,
    Instant permitExpiresAt,
    AuthenticatedCaller caller,
    String authorizationLeaseJwt) {
  public ReserveInventoryCommand(
      UUID customerId,
      UUID campaignId,
      UUID performanceId,
      String idempotencyKey,
      List<RequestedItem> items,
      Instant authLeaseExpiresAt,
      String permitBindingKey,
      Instant permitExpiresAt) {
    this(
        customerId,
        campaignId,
        performanceId,
        idempotencyKey,
        items,
        authLeaseExpiresAt,
        permitBindingKey,
        permitExpiresAt,
        null,
        null);
  }

  public ReserveInventoryCommand {
    Objects.requireNonNull(customerId, "customerId required");
    Objects.requireNonNull(campaignId, "campaignId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    if (idempotencyKey == null || idempotencyKey.isBlank()) {
      throw new IllegalArgumentException("idempotencyKey required");
    }
    items = List.copyOf(Objects.requireNonNull(items, "items required"));
    if (items.isEmpty()) {
      throw new IllegalArgumentException("At least one item is required");
    }
  }
}
