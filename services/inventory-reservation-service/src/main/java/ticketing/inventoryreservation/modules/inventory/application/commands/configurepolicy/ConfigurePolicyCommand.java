package ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy;

import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

public record ConfigurePolicyCommand(
    String operationId,
    String action,
    UUID performanceId,
    UUID campaignId,
    OfferPolicy offerPolicy,
    Integer dedicatedAllocationTotal,
    Integer totalQuantityCap,
    Integer targetLaneId) {
  public ConfigurePolicyCommand(
      String operationId,
      String action,
      UUID performanceId,
      UUID campaignId,
      OfferPolicy offerPolicy,
      Integer dedicatedAllocationTotal,
      Integer totalQuantityCap) {
    this(
        operationId,
        action,
        performanceId,
        campaignId,
        offerPolicy,
        dedicatedAllocationTotal,
        totalQuantityCap,
        null);
  }

  public ConfigurePolicyCommand {
    Objects.requireNonNull(operationId, "operationId required");
    Objects.requireNonNull(action, "action required");
    Objects.requireNonNull(performanceId, "performanceId required");
  }

  public ConfigurePolicyCommand forSingleLane(int laneId) {
    return new ConfigurePolicyCommand(
        operationId,
        action,
        performanceId,
        campaignId,
        offerPolicy,
        dedicatedAllocationTotal,
        totalQuantityCap,
        laneId);
  }
}
