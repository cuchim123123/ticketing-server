package ticketing.campaign.modules.campaign.application.commands.amendcampaignofferdraft;

import java.util.UUID;

public record AmendCampaignOfferDraftCommand(
    UUID offerId,
    Long priceAmount,
    String currency,
    String inventorySourceType,
    Integer requestedAllocationQuantity,
    Integer quantityCap,
    String status) {}
