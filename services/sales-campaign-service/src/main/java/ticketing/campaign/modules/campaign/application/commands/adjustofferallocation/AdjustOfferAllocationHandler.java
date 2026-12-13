package ticketing.campaign.modules.campaign.application.commands.adjustofferallocation;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.campaign.modules.campaign.application.exceptions.CampaignNotFoundException;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignIdGenerator;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignLifecyclePort;
import ticketing.campaign.modules.campaign.application.ports.outbound.CatalogPolicyLookupPort;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.entities.CampaignOffer;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionMode;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignStatus;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferId;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

public final class AdjustOfferAllocationHandler {
  private static final int PLATFORM_CHECKOUT_DURATION_SECONDS = 600;

  private final SalesCampaignRepository repository;
  private final CampaignLifecyclePort lifecyclePort;
  private final CampaignIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final CatalogPolicyLookupPort catalogPolicyLookup;
  private final Clock clock;

  public AdjustOfferAllocationHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this(repository, lifecyclePort, idGenerator, transactions, null, clock);
  }

  public AdjustOfferAllocationHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      CatalogPolicyLookupPort catalogPolicyLookup,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.lifecyclePort = Objects.requireNonNull(lifecyclePort, "lifecyclePort required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.catalogPolicyLookup = catalogPolicyLookup;
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public AdjustOfferAllocationResult handle(AdjustOfferAllocationCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID opId = command.operationId() != null ? command.operationId() : idGenerator.nextMessageId();
    Optional<CatalogPolicyLookupPort.PerformancePolicyCutoffs> cutoffsOpt =
        resolveOfferCutoffsOutsideTx(command.campaignId(), command.offerId());
    return transactions.execute(
        () -> {
          SalesCampaign campaign =
              repository
                  .findByIdForUpdate(new CampaignId(command.campaignId()))
                  .orElseThrow(
                      () ->
                          new CampaignNotFoundException(
                              "Campaign not found: " + command.campaignId()));
          CampaignOffer updated =
              campaign.adjustOfferAllocation(
                  new OfferId(command.offerId()),
                  command.requestedAllocationQuantity(),
                  command.quantityCap(),
                  command.chargeableConsumption(),
                  now);
          SalesCampaign saved = repository.save(campaign);
          if (saved.status() == CampaignStatus.ACTIVE) {
            boolean controlled = saved.admissionPolicy().mode() == AdmissionMode.CONTROLLED;
            StringBuilder groupsJson = new StringBuilder("[");
            boolean firstGroup = true;
            for (UUID groupId : saved.eligibilityPolicy().eligibleCustomerGroupIds()) {
              if (!firstGroup) {
                groupsJson.append(',');
              }
              firstGroup = false;
              groupsJson.append('"').append(groupId).append('"');
            }
            groupsJson.append(']');
            StringBuilder offerJson = new StringBuilder();
            offerJson
                .append("{\"offerId\":\"")
                .append(updated.id().value())
                .append("\",\"performanceId\":\"")
                .append(updated.performanceId())
                .append("\",\"categoryId\":\"")
                .append(updated.categoryId())
                .append("\",\"offerVersion\":")
                .append(saved.revision())
                .append(",\"priceMinorUnits\":")
                .append(updated.price().amountMinorUnits())
                .append(",\"currency\":\"")
                .append(updated.price().currency())
                .append("\",\"sourceType\":\"")
                .append(updated.inventorySource().type().name())
                .append("\"");
            if (updated.inventorySource().requestedAllocationQuantity() != null) {
              offerJson
                  .append(",\"requestedAllocationQuantity\":")
                  .append(updated.inventorySource().requestedAllocationQuantity());
            }
            if (updated.inventorySource().quantityCap() != null) {
              offerJson.append(",\"quantityCap\":").append(updated.inventorySource().quantityCap());
            }
            if (cutoffsOpt.isPresent()) {
              CatalogPolicyLookupPort.PerformancePolicyCutoffs cutoffs = cutoffsOpt.get();
              offerJson
                  .append(",\"lastSellableAt\":\"")
                  .append(cutoffs.lastSellableAt())
                  .append("\",\"checkInClosesAt\":\"")
                  .append(cutoffs.checkInClosesAt())
                  .append("\"");
            }
            offerJson
                .append(",\"startsAt\":\"")
                .append(saved.window().startsAt())
                .append("\",\"endsAt\":\"")
                .append(saved.window().endsAt())
                .append("\",\"checkoutDurationSeconds\":")
                .append(PLATFORM_CHECKOUT_DURATION_SECONDS)
                .append(",\"customerLimit\":")
                .append(saved.purchasePolicy().customerLimit())
                .append(",\"requiresPermit\":")
                .append(controlled)
                .append(",\"visibility\":\"")
                .append(saved.eligibilityPolicy().visibility().name())
                .append("\",\"eligibleCustomerGroupIds\":")
                .append(groupsJson)
                .append('}');
            String payload =
                "{\"campaignId\":\""
                    + saved.id().value()
                    + "\",\"eventId\":\""
                    + saved.eventId()
                    + "\",\"offerId\":\""
                    + updated.id().value()
                    + "\",\"performanceId\":\""
                    + updated.performanceId()
                    + "\",\"categoryId\":\""
                    + updated.categoryId()
                    + "\",\"visibility\":\""
                    + saved.eligibilityPolicy().visibility().name()
                    + "\",\"eligibleCustomerGroupIds\":"
                    + groupsJson
                    + ",\"revision\":"
                    + saved.revision()
                    + ",\"requestedAllocationQuantity\":"
                    + updated.inventorySource().requestedAllocationQuantity()
                    + ",\"quantityCap\":"
                    + updated.inventorySource().quantityCap()
                    + ",\"offers\":["
                    + offerJson
                    + "]}";
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "SalesCampaign",
                saved.id().value(),
                saved.version(),
                "AdjustCampaignAllocation",
                "SQS",
                "inventory.commands.fifo",
                "campaign:" + saved.id().value(),
                opId,
                opId,
                payload,
                now);
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "SalesCampaign",
                saved.id().value(),
                saved.version(),
                "CampaignRevisionPublished",
                "KAFKA",
                "campaign.events",
                saved.id().value().toString(),
                opId,
                opId,
                payload,
                now);
          }
          return new AdjustOfferAllocationResult(
              saved.id().value(),
              updated.id().value(),
              saved.revision(),
              updated.inventorySource().type().name(),
              updated.inventorySource().requestedAllocationQuantity(),
              updated.inventorySource().quantityCap(),
              saved.updatedAt());
        });
  }

  private Optional<CatalogPolicyLookupPort.PerformancePolicyCutoffs> resolveOfferCutoffsOutsideTx(
      UUID campaignId, UUID offerId) {
    if (catalogPolicyLookup == null) {
      return Optional.empty();
    }
    return repository
        .findById(new CampaignId(campaignId))
        .flatMap(
            campaign ->
                campaign.offers().stream()
                    .filter(o -> o.id().value().equals(offerId))
                    .findFirst()
                    .flatMap(
                        o -> catalogPolicyLookup.findPerformancePolicyCutoffs(o.performanceId())));
  }
}
