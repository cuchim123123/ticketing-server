package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.entities.CampaignOffer;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionMode;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignStatus;
import ticketing.campaign.modules.campaign.domain.valueobjects.EligibilityPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.InventorySource;
import ticketing.campaign.modules.campaign.domain.valueobjects.InventorySourceType;
import ticketing.campaign.modules.campaign.domain.valueobjects.Money;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferId;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferStatus;
import ticketing.campaign.modules.campaign.domain.valueobjects.PurchasePolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.QueueOrderPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.SalesWindow;
import ticketing.campaign.modules.campaign.domain.valueobjects.Visibility;

public class JpaSalesCampaignRepository implements SalesCampaignRepository {
  private final SpringDataSalesCampaignRepository campaignRepository;
  private final SpringDataCampaignOfferRepository offerRepository;
  private final SpringDataCampaignRevisionRepository revisionRepository;
  private final ObjectMapper objectMapper;

  public JpaSalesCampaignRepository(
      SpringDataSalesCampaignRepository campaignRepository,
      SpringDataCampaignOfferRepository offerRepository,
      SpringDataCampaignRevisionRepository revisionRepository,
      ObjectMapper objectMapper) {
    this.campaignRepository = Objects.requireNonNull(campaignRepository, "campaignRepository");
    this.offerRepository = Objects.requireNonNull(offerRepository, "offerRepository");
    this.revisionRepository = Objects.requireNonNull(revisionRepository, "revisionRepository");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper").copy();
  }

  @Override
  public Optional<SalesCampaign> findById(CampaignId id) {
    return campaignRepository.findById(id.value()).map(this::hydrate);
  }

  @Override
  public Optional<SalesCampaign> findByIdForUpdate(CampaignId id) {
    return campaignRepository.findByIdForUpdate(id.value()).map(this::hydrate);
  }

  @Override
  public Optional<SalesCampaign> findByOfferId(OfferId offerId) {
    return offerRepository
        .findById(offerId.value())
        .flatMap(row -> findById(new CampaignId(row.getCampaignId())));
  }

  @Override
  public List<SalesCampaign> findByEventId(UUID eventId) {
    return campaignRepository.findByEventIdOrderByStartsAtAsc(eventId).stream()
        .map(this::hydrate)
        .toList();
  }

  @Override
  public SalesCampaign save(SalesCampaign campaign) {
    SalesCampaignJpaEntity existing =
        campaignRepository.findById(campaign.id().value()).orElse(null);
    SalesCampaignJpaEntity saved;
    if (existing == null) {
      saved =
          campaignRepository.saveAndFlush(
              new SalesCampaignJpaEntity(
                  campaign.id().value(),
                  campaign.eventId(),
                  campaign.name(),
                  campaign.eligibilityPolicy().visibility().name(),
                  campaign.window().startsAt(),
                  campaign.window().endsAt(),
                  campaign.admissionPolicy().mode().name(),
                  campaign.admissionPolicy().queueOrderPolicy() == null
                      ? null
                      : campaign.admissionPolicy().queueOrderPolicy().name(),
                  campaign.admissionPolicy().prequeueOpensAt(),
                  campaign.admissionPolicy().permitTtlSeconds(),
                  campaign.purchasePolicy().customerLimit(),
                  campaign.status().name(),
                  campaign.revision(),
                  campaign.version(),
                  campaign.createdAt(),
                  campaign.updatedAt()));
    } else {
      if (existing.getVersion() != campaign.version()) {
        throw new org.springframework.orm.ObjectOptimisticLockingFailureException(
            SalesCampaignJpaEntity.class, campaign.id().value());
      }
      existing.setName(campaign.name());
      existing.setVisibility(campaign.eligibilityPolicy().visibility().name());
      existing.setStartsAt(campaign.window().startsAt());
      existing.setEndsAt(campaign.window().endsAt());
      existing.setAdmissionMode(campaign.admissionPolicy().mode().name());
      existing.setQueueOrderPolicy(
          campaign.admissionPolicy().queueOrderPolicy() == null
              ? null
              : campaign.admissionPolicy().queueOrderPolicy().name());
      existing.setPrequeueOpensAt(campaign.admissionPolicy().prequeueOpensAt());
      existing.setPermitTtlSeconds(campaign.admissionPolicy().permitTtlSeconds());
      existing.setCustomerLimit(campaign.purchasePolicy().customerLimit());
      existing.setStatus(campaign.status().name());
      existing.setRevision(campaign.revision());
      existing.setUpdatedAt(campaign.updatedAt());
      saved = campaignRepository.saveAndFlush(existing);
    }

    campaignRepository.deleteEligibleGroups(saved.getId());
    for (UUID groupId : campaign.eligibilityPolicy().eligibleCustomerGroupIds()) {
      campaignRepository.insertEligibleGroup(saved.getId(), groupId);
    }

    for (CampaignOffer offer : campaign.offers()) {
      CampaignOfferJpaEntity existingOffer =
          offerRepository.findById(offer.id().value()).orElse(null);
      if (existingOffer == null) {
        offerRepository.saveAndFlush(
            new CampaignOfferJpaEntity(
                offer.id().value(),
                saved.getId(),
                offer.performanceId(),
                offer.categoryId(),
                offer.price().amountMinorUnits(),
                offer.price().currency(),
                offer.inventorySource().type().name(),
                offer.inventorySource().requestedAllocationQuantity(),
                offer.inventorySource().quantityCap(),
                offer.status().name(),
                offer.version(),
                offer.createdAt(),
                offer.updatedAt()));
      } else {
        existingOffer.setPriceAmount(offer.price().amountMinorUnits());
        existingOffer.setCurrency(offer.price().currency());
        existingOffer.setInventorySourceType(offer.inventorySource().type().name());
        existingOffer.setRequestedAllocationQuantity(
            offer.inventorySource().requestedAllocationQuantity());
        existingOffer.setQuantityCap(offer.inventorySource().quantityCap());
        existingOffer.setStatus(offer.status().name());
        existingOffer.setUpdatedAt(offer.updatedAt());
        offerRepository.saveAndFlush(existingOffer);
      }
    }

    if (!revisionRepository.existsByCampaignIdAndRevision(saved.getId(), campaign.revision())) {
      revisionRepository.saveAndFlush(
          new CampaignRevisionJpaEntity(
              CampaignUuidGenerator.nextUuidV7(),
              saved.getId(),
              campaign.revision(),
              serializeSnapshot(campaign),
              campaign.updatedAt()));
    }

    return hydrate(saved);
  }

  private SalesCampaign hydrate(SalesCampaignJpaEntity entity) {
    Set<UUID> groups =
        campaignRepository.findEligibleGroupIds(entity.getId()).stream()
            .map(UUID::fromString)
            .collect(java.util.stream.Collectors.toSet());
    List<CampaignOffer> offers =
        offerRepository.findByCampaignIdOrderByCreatedAtAsc(entity.getId()).stream()
            .map(
                row ->
                    CampaignOffer.reconstitute(
                        new OfferId(row.getId()),
                        row.getPerformanceId(),
                        row.getCategoryId(),
                        new Money(row.getPriceAmount(), row.getCurrency()),
                        new InventorySource(
                            InventorySourceType.valueOf(row.getInventorySourceType()),
                            row.getRequestedAllocationQuantity(),
                            row.getQuantityCap()),
                        OfferStatus.valueOf(row.getStatus()),
                        row.getVersion(),
                        row.getCreatedAt(),
                        row.getUpdatedAt()))
            .toList();
    return SalesCampaign.reconstitute(
        new CampaignId(entity.getId()),
        entity.getEventId(),
        entity.getName(),
        new EligibilityPolicy(Visibility.valueOf(entity.getVisibility()), groups),
        new SalesWindow(entity.getStartsAt(), entity.getEndsAt()),
        new AdmissionPolicy(
            AdmissionMode.valueOf(entity.getAdmissionMode()),
            entity.getQueueOrderPolicy() == null
                ? null
                : QueueOrderPolicy.valueOf(entity.getQueueOrderPolicy()),
            entity.getPrequeueOpensAt(),
            entity.getPermitTtlSeconds()),
        new PurchasePolicy(entity.getCustomerLimit()),
        CampaignStatus.valueOf(entity.getStatus()),
        entity.getRevision(),
        entity.getVersion(),
        entity.getCreatedAt(),
        entity.getUpdatedAt(),
        offers);
  }

  private String serializeSnapshot(SalesCampaign campaign) {
    Map<String, Object> snapshot = new LinkedHashMap<>();
    snapshot.put("campaignId", campaign.id().value().toString());
    snapshot.put("revision", campaign.revision());
    snapshot.put("name", campaign.name());
    snapshot.put("visibility", campaign.eligibilityPolicy().visibility().name());
    snapshot.put("admissionMode", campaign.admissionPolicy().mode().name());
    snapshot.put("offerCount", campaign.offers().size());
    try {
      return objectMapper.writeValueAsString(snapshot);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed to serialize campaign revision snapshot", ex);
    }
  }
}
