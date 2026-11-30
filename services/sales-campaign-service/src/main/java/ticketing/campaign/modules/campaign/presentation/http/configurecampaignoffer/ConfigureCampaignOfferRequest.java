package ticketing.campaign.modules.campaign.presentation.http.configurecampaignoffer;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import java.util.UUID;

public record ConfigureCampaignOfferRequest(
    @NotNull UUID performanceId,
    @NotNull UUID categoryId,
    @PositiveOrZero long priceAmount,
    @NotBlank String currency,
    @NotBlank String inventorySourceType,
    Integer requestedAllocationQuantity,
    Integer quantityCap) {}
