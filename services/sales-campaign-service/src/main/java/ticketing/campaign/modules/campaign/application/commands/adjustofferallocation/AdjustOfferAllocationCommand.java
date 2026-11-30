package ticketing.campaign.modules.campaign.application.commands.adjustofferallocation;

import java.util.UUID;

public record AdjustOfferAllocationCommand(
    UUID campaignId,
    UUID offerId,
    Integer requestedAllocationQuantity,
    Integer quantityCap,
    int chargeableConsumption,
    UUID operationId) {}
