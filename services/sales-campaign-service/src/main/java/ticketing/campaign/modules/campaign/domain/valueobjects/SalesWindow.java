package ticketing.campaign.modules.campaign.domain.valueobjects;

import java.time.Instant;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;

public record SalesWindow(Instant startsAt, Instant endsAt) {
  public SalesWindow {
    if (startsAt == null || endsAt == null) {
      throw new CampaignDomainException("Campaign start and end timestamps are required");
    }
    if (!startsAt.isBefore(endsAt)) {
      throw new CampaignDomainException("Campaign startsAt must be strictly before endsAt");
    }
  }
}
