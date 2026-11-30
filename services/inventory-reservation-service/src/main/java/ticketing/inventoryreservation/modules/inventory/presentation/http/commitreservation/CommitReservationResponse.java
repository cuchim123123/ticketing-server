package ticketing.inventoryreservation.modules.inventory.presentation.http.commitreservation;

import java.util.UUID;

public record CommitReservationResponse(
    String operationId, UUID reservationId, String status, long epoch, long sequence) {}
