package ticketing.campaign.modules.campaign.application.commands.configurecampaignoffer;

import java.util.UUID;

public record ConfigureCampaignOfferCommand(
    UUID campaignId,
    UUID performanceId,
    UUID categoryId,
    long priceAmount,
    String currency,
    String inventorySourceType,
    Integer requestedAllocationQuantity,
    Integer quantityCap) {}
