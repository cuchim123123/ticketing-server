package ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff;

public record ProcessHandoffCommand(int maxMessages) {
  public ProcessHandoffCommand {
    if (maxMessages <= 0) {
      throw new IllegalArgumentException("maxMessages must be positive");
    }
  }
}
