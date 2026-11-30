package ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation;

import java.util.UUID;

public record ReleaseReservationResult(
    String operationId, UUID reservationId, String status, long epoch, long sequence) {}
