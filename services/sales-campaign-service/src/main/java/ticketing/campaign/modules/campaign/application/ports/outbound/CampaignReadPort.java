package ticketing.campaign.modules.campaign.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;
import ticketing.campaign.modules.campaign.application.models.SalesCampaignView;

public interface CampaignReadPort {
  Optional<SalesCampaignView> findVisibleCampaignById(
      UUID campaignId, boolean isOrganizerAdmin, Set<UUID> callerGroupIds);

  List<SalesCampaignView> listVisibleByEventId(
      UUID eventId, boolean isOrganizerAdmin, Set<UUID> callerGroupIds);

  Optional<List<CampaignOfferView>> findVisibleOffersByCampaignId(
      UUID campaignId, boolean isOrganizerAdmin, Set<UUID> callerGroupIds);

  default List<SalesCampaignView> listAllCampaignViews() {
    return List.of();
  }

  default List<CampaignOfferView> listEffectiveOffersByPerformanceId(UUID performanceId) {
    return List.of();
  }
}
