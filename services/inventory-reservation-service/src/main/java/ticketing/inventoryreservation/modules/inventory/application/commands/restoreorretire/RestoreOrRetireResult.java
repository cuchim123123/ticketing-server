package ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire;

import java.util.UUID;

public record RestoreOrRetireResult(
    String operationId, UUID reservationId, String disposition, long sequence) {}
