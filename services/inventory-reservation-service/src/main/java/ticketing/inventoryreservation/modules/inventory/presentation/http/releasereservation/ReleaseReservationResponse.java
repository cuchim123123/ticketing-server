package ticketing.inventoryreservation.modules.inventory.presentation.http.releasereservation;

import java.util.UUID;

public record ReleaseReservationResponse(
    String operationId, UUID reservationId, String status, long epoch, long sequence) {}
