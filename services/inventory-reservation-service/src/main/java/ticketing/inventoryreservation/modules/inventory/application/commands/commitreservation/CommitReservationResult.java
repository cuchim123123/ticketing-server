package ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation;

import java.util.UUID;

public record CommitReservationResult(
    String operationId, UUID reservationId, String status, long epoch, long sequence) {}
