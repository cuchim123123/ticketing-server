package ticketing.projection.modules.readmodel.application.models;

public record LaneAvailabilityInput(
    int laneId, int availableSourceStock, Integer remainingOfferQuota) {}
