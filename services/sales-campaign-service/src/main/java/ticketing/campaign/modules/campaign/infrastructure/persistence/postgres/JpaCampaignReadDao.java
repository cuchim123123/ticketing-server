package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;
import ticketing.campaign.modules.campaign.application.models.SalesCampaignView;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignReadPort;

public final class JpaCampaignReadDao implements CampaignReadPort {
  private static final String VISIBILITY_PUBLIC = "PUBLIC";

  private final SpringDataSalesCampaignRepository campaignRepository;
  private final SpringDataCampaignOfferRepository offerRepository;

  public JpaCampaignReadDao(
      SpringDataSalesCampaignRepository campaignRepository,
      SpringDataCampaignOfferRepository offerRepository) {
    this.campaignRepository =
        Objects.requireNonNull(campaignRepository, "campaignRepository required");
    this.offerRepository = Objects.requireNonNull(offerRepository, "offerRepository required");
  }

  @Override
  public Optional<SalesCampaignView> findVisibleCampaignById(
      UUID campaignId, boolean isOrganizerAdmin, Set<UUID> callerGroupIds) {
    return campaignRepository
        .findById(campaignId)
        .flatMap(entity -> toVisibleView(entity, isOrganizerAdmin, callerGroupIds));
  }

  @Override
  public List<SalesCampaignView> listVisibleByEventId(
      UUID eventId, boolean isOrganizerAdmin, Set<UUID> callerGroupIds) {
    return campaignRepository.findByEventIdOrderByStartsAtAsc(eventId).stream()
        .flatMap(entity -> toVisibleView(entity, isOrganizerAdmin, callerGroupIds).stream())
        .toList();
  }

  @Override
  public Optional<List<CampaignOfferView>> findVisibleOffersByCampaignId(
      UUID campaignId, boolean isOrganizerAdmin, Set<UUID> callerGroupIds) {
    return campaignRepository
        .findById(campaignId)
        .filter(entity -> isVisible(entity, isOrganizerAdmin, callerGroupIds))
        .map(entity -> loadOffers(entity.getId()));
  }

  private Optional<SalesCampaignView> toVisibleView(
      SalesCampaignJpaEntity entity, boolean isOrganizerAdmin, Set<UUID> callerGroupIds) {
    Set<UUID> groups = loadGroupIds(entity.getId());
    if (!isVisible(entity.getVisibility(), groups, isOrganizerAdmin, callerGroupIds)) {
      return Optional.empty();
    }
    List<CampaignOfferView> offers = loadOffers(entity.getId());
    return Optional.of(
        new SalesCampaignView(
            entity.getId(),
            entity.getEventId(),
            entity.getName(),
            entity.getVisibility(),
            isOrganizerAdmin ? groups : null,
            entity.getStartsAt(),
            entity.getEndsAt(),
            entity.getAdmissionMode(),
            entity.getQueueOrderPolicy(),
            entity.getPrequeueOpensAt(),
            entity.getPermitTtlSeconds(),
            entity.getCustomerLimit(),
            entity.getStatus(),
            entity.getRevision(),
            entity.getVersion(),
            entity.getCreatedAt(),
            entity.getUpdatedAt(),
            offers));
  }

  private boolean isVisible(
      SalesCampaignJpaEntity entity, boolean isOrganizerAdmin, Set<UUID> callerGroupIds) {
    if (isOrganizerAdmin || VISIBILITY_PUBLIC.equals(entity.getVisibility())) {
      return true;
    }
    return isVisible(entity.getVisibility(), loadGroupIds(entity.getId()), false, callerGroupIds);
  }

  private static boolean isVisible(
      String visibility,
      Set<UUID> eligibleGroups,
      boolean isOrganizerAdmin,
      Set<UUID> callerGroupIds) {
    if (isOrganizerAdmin || VISIBILITY_PUBLIC.equals(visibility)) {
      return true;
    }
    if (callerGroupIds == null || callerGroupIds.isEmpty()) {
      return false;
    }
    for (UUID g : callerGroupIds) {
      if (eligibleGroups.contains(g)) {
        return true;
      }
    }
    return false;
  }

  private Set<UUID> loadGroupIds(UUID campaignId) {
    return campaignRepository.findEligibleGroupIds(campaignId).stream()
        .map(UUID::fromString)
        .collect(Collectors.toUnmodifiableSet());
  }

  private List<CampaignOfferView> loadOffers(UUID campaignId) {
    return offerRepository.findByCampaignIdOrderByCreatedAtAsc(campaignId).stream()
        .map(
            row ->
                new CampaignOfferView(
                    row.getId(),
                    campaignId,
                    row.getPerformanceId(),
                    row.getCategoryId(),
                    row.getPriceAmount(),
                    row.getCurrency(),
                    row.getInventorySourceType(),
                    row.getRequestedAllocationQuantity(),
                    row.getQuantityCap(),
                    row.getStatus(),
                    row.getVersion(),
                    row.getCreatedAt(),
                    row.getUpdatedAt()))
        .toList();
  }
}
