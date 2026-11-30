package ticketing.campaign.modules.campaign.presentation.http.adjustofferallocation;

import java.time.Instant;
import java.util.UUID;

public record AdjustOfferAllocationResponse(
    UUID campaignId,
    UUID offerId,
    long revision,
    String inventorySourceType,
    Integer requestedAllocationQuantity,
    Integer quantityCap,
    Instant updatedAt) {}
