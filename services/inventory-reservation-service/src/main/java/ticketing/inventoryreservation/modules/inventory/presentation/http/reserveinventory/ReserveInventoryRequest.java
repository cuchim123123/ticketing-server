package ticketing.inventoryreservation.modules.inventory.presentation.http.reserveinventory;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import java.util.List;
import java.util.UUID;

public record ReserveInventoryRequest(
    @NotNull UUID campaignId,
    @NotNull UUID performanceId,
    @NotEmpty List<@Valid Item> items,
    String permitBindingKey) {
  public ReserveInventoryRequest {
    items = items == null ? List.of() : List.copyOf(items);
  }

  public record Item(@NotNull UUID offerId, @Min(1) long offerVersion, @Min(1) int quantity) {}
}
