package ticketing.campaign.modules.campaign.domain.valueobjects;

import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;

public record InventorySource(
    InventorySourceType type, Integer requestedAllocationQuantity, Integer quantityCap) {
  public InventorySource {
    if (type == null) {
      throw new CampaignDomainException("Inventory source type is required");
    }
    if (type == InventorySourceType.GENERAL && requestedAllocationQuantity != null) {
      throw new CampaignDomainException(
          "GENERAL inventory source must not specify requestedAllocationQuantity");
    }
    if (type == InventorySourceType.DEDICATED
        && (requestedAllocationQuantity == null || requestedAllocationQuantity <= 0)) {
      throw new CampaignDomainException(
          "DEDICATED inventory source requires strictly positive requestedAllocationQuantity");
    }
    if (quantityCap != null) {
      if (quantityCap <= 0) {
        throw new CampaignDomainException("quantityCap must be strictly positive when set");
      }
      if (requestedAllocationQuantity != null && quantityCap > requestedAllocationQuantity) {
        throw new CampaignDomainException(
            "quantityCap cannot exceed requestedAllocationQuantity for DEDICATED sourcing");
      }
    }
  }
}
