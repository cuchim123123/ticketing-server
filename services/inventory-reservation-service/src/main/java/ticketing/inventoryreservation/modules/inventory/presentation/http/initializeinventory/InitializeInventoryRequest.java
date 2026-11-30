package ticketing.inventoryreservation.modules.inventory.presentation.http.initializeinventory;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import java.util.Map;
import java.util.UUID;

public record InitializeInventoryRequest(
    @NotBlank String operationId,
    @NotNull UUID performanceId,
    @Min(1) @Max(64) int laneCount,
    @NotEmpty Map<UUID, Integer> configuredCapacityByCategory) {
  public InitializeInventoryRequest {
    configuredCapacityByCategory =
        configuredCapacityByCategory == null ? Map.of() : Map.copyOf(configuredCapacityByCategory);
  }
}
