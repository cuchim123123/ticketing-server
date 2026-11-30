package ticketing.campaign.modules.campaign.presentation.http.adjustofferallocation;

import jakarta.validation.constraints.Min;
import java.util.UUID;

public record AdjustOfferAllocationRequest(
    Integer requestedAllocationQuantity,
    Integer quantityCap,
    @Min(0) int chargeableConsumption,
    UUID operationId) {}
