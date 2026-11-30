package ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding;

import java.util.Objects;
import java.util.UUID;

public record ManageGrantBindingCommand(
    String operationId, UUID performanceId, int laneId, boolean revoke, String bindingKey) {
  public ManageGrantBindingCommand {
    Objects.requireNonNull(operationId, "operationId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(bindingKey, "bindingKey required");
  }
}
