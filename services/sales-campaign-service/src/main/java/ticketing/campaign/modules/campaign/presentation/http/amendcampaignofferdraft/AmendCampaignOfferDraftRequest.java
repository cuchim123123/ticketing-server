package ticketing.campaign.modules.campaign.presentation.http.amendcampaignofferdraft;

import jakarta.validation.constraints.PositiveOrZero;

public record AmendCampaignOfferDraftRequest(
    @PositiveOrZero Long priceAmount,
    String currency,
    String inventorySourceType,
    Integer requestedAllocationQuantity,
    Integer quantityCap,
    String status) {}
