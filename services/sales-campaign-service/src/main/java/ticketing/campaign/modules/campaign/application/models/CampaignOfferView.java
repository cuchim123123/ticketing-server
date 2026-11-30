package ticketing.campaign.modules.campaign.application.models;

import java.time.Instant;
import java.util.UUID;

public record CampaignOfferView(
    UUID offerId,
    UUID campaignId,
    UUID performanceId,
    UUID categoryId,
    long priceAmount,
    String currency,
    String inventorySourceType,
    Integer requestedAllocationQuantity,
    Integer quantityCap,
    String status,
    long version,
    Instant createdAt,
    Instant updatedAt) {}
