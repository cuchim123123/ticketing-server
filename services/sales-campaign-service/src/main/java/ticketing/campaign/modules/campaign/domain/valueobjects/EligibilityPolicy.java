package ticketing.campaign.modules.campaign.domain.valueobjects;

import java.util.Set;
import java.util.UUID;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;

public record EligibilityPolicy(Visibility visibility, Set<UUID> eligibleCustomerGroupIds) {
  public EligibilityPolicy {
    if (visibility == null) {
      visibility = Visibility.PUBLIC;
    }
    Set<UUID> normalized =
        eligibleCustomerGroupIds == null ? Set.of() : Set.copyOf(eligibleCustomerGroupIds);
    if (visibility == Visibility.RESTRICTED && normalized.isEmpty()) {
      throw new CampaignDomainException(
          "RESTRICTED campaign must specify at least one eligible customer group");
    }
    if (visibility == Visibility.PUBLIC && !normalized.isEmpty()) {
      throw new CampaignDomainException(
          "PUBLIC campaign must not restrict access by customer group");
    }
    eligibleCustomerGroupIds = normalized;
  }

  public boolean isVisibleTo(boolean isOrganizerAdmin, Set<UUID> callerGroups) {
    if (isOrganizerAdmin || visibility == Visibility.PUBLIC) {
      return true;
    }
    if (callerGroups == null || callerGroups.isEmpty()) {
      return false;
    }
    return callerGroups.stream().anyMatch(eligibleCustomerGroupIds::contains);
  }
}
