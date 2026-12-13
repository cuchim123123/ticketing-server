package ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record ManageGrantBindingCommand(
    String operationId,
    UUID performanceId,
    int laneId,
    boolean revoke,
    String bindingKey,
    UUID customerId,
    UUID campaignId,
    Instant expiresAt) {
  public ManageGrantBindingCommand(
      String operationId, UUID performanceId, int laneId, boolean revoke, String bindingKey) {
    this(operationId, performanceId, laneId, revoke, bindingKey, null, null, null);
  }

  public ManageGrantBindingCommand {
    Objects.requireNonNull(operationId, "operationId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(bindingKey, "bindingKey required");
  }
}
