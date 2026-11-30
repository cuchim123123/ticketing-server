package ticketing.inventoryreservation.modules.inventory.presentation.http.commitreservation;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record CommitReservationRequest(
    @NotBlank String operationId, @NotNull UUID performanceId, @Min(0) int laneId) {}
