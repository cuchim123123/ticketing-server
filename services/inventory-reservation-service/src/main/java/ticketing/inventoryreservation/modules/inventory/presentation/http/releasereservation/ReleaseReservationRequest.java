package ticketing.inventoryreservation.modules.inventory.presentation.http.releasereservation;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record ReleaseReservationRequest(
    @NotBlank String operationId,
    @NotNull UUID performanceId,
    @Min(0) int laneId,
    @NotBlank String releaseAuthorizationId,
    boolean stillSellable) {}
