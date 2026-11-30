package ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff;

public record ProcessHandoffResult(
    int appliedBatches, int duplicateBatches, int sealsProcessed, int poisonStaged) {}
