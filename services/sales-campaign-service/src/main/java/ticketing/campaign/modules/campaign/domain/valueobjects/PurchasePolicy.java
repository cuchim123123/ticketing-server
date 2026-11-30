package ticketing.campaign.modules.campaign.domain.valueobjects;

import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;

public record PurchasePolicy(int customerLimit) {
  public PurchasePolicy {
    if (customerLimit <= 0) {
      throw new CampaignDomainException("customerLimit must be strictly positive");
    }
  }
}
