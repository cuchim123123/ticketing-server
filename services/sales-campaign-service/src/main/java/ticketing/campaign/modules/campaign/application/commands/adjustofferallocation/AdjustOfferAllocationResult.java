package ticketing.campaign.modules.campaign.application.commands.adjustofferallocation;

import java.time.Instant;
import java.util.UUID;

public record AdjustOfferAllocationResult(
    UUID campaignId,
    UUID offerId,
    long revision,
    String inventorySourceType,
    Integer requestedAllocationQuantity,
    Integer quantityCap,
    Instant updatedAt) {}
