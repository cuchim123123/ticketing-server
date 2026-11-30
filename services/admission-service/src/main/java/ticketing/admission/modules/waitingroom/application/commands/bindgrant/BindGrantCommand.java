package ticketing.admission.modules.waitingroom.application.commands.bindgrant;

import java.util.Objects;
import java.util.UUID;

public record BindGrantCommand(UUID grantId, UUID customerId, UUID performanceId, int laneId) {
  public BindGrantCommand {
    Objects.requireNonNull(grantId, "grantId required");
    Objects.requireNonNull(customerId, "customerId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    if (laneId < 0) {
      throw new IllegalArgumentException("laneId must be non-negative");
    }
  }
}
