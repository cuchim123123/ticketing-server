package ticketing.campaign.modules.campaign.application.commands.activatecampaign;

import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import ticketing.campaign.modules.campaign.application.exceptions.CampaignNotFoundException;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignIdGenerator;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignLifecyclePort;
import ticketing.campaign.modules.campaign.application.ports.outbound.CatalogPolicyLookupPort;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionMode;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignStatus;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferStatus;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

public final class ActivateCampaignHandler {
  private static final int PLATFORM_CHECKOUT_DURATION_SECONDS = 600;

  private final SalesCampaignRepository repository;
  private final CampaignLifecyclePort lifecyclePort;
  private final CampaignIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final CatalogPolicyLookupPort catalogPolicyLookup;
  private final Clock clock;

  public ActivateCampaignHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this(repository, lifecyclePort, idGenerator, transactions, null, clock);
  }

  public ActivateCampaignHandler(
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

  public ActivateCampaignResult handle(ActivateCampaignCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID opId = command.operationId() != null ? command.operationId() : idGenerator.nextMessageId();
    Map<UUID, CatalogPolicyLookupPort.PerformancePolicyCutoffs> cutoffsByPerf =
        resolvePerformanceCutoffsOutsideTx(command.campaignId());
    return transactions.execute(
        () -> {
          SalesCampaign campaign =
              repository
                  .findByIdForUpdate(new CampaignId(command.campaignId()))
                  .orElseThrow(
                      () ->
                          new CampaignNotFoundException(
                              "Campaign not found: " + command.campaignId()));
          boolean wasDraft = campaign.status() == CampaignStatus.DRAFT;
          campaign.beginActivation(now);
          SalesCampaign saved = repository.save(campaign);
          boolean controlled = saved.admissionPolicy().mode() == AdmissionMode.CONTROLLED;
          Set<String> required =
              controlled ? Set.of("INVENTORY", "ADMISSION") : Set.of("INVENTORY");
          if (wasDraft) {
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
            StringBuilder offersJson = new StringBuilder("[");
            boolean firstOffer = true;
            int activeOfferCount = 0;
            for (var offer : saved.offers()) {
              if (offer.status() != OfferStatus.ACTIVE) {
                continue;
              }
              activeOfferCount++;
              if (!firstOffer) {
                offersJson.append(',');
              }
              firstOffer = false;
              offersJson
                  .append("{\"offerId\":\"")
                  .append(offer.id().value())
                  .append("\",\"performanceId\":\"")
                  .append(offer.performanceId())
                  .append("\",\"categoryId\":\"")
                  .append(offer.categoryId())
                  .append("\",\"offerVersion\":")
                  .append(saved.revision())
                  .append(",\"priceMinorUnits\":")
                  .append(offer.price().amountMinorUnits())
                  .append(",\"currency\":\"")
                  .append(escapeJson(offer.price().currency()))
                  .append("\",\"sourceType\":\"")
                  .append(offer.inventorySource().type().name())
                  .append("\"");
              if (offer.inventorySource().requestedAllocationQuantity() != null) {
                offersJson
                    .append(",\"requestedAllocationQuantity\":")
                    .append(offer.inventorySource().requestedAllocationQuantity());
              }
              if (offer.inventorySource().quantityCap() != null) {
                offersJson
                    .append(",\"quantityCap\":")
                    .append(offer.inventorySource().quantityCap());
              }
              CatalogPolicyLookupPort.PerformancePolicyCutoffs cutoffs =
                  cutoffsByPerf.get(offer.performanceId());
              if (cutoffs != null) {
                offersJson
                    .append(",\"lastSellableAt\":\"")
                    .append(cutoffs.lastSellableAt())
                    .append("\",\"checkInClosesAt\":\"")
                    .append(cutoffs.checkInClosesAt())
                    .append("\"");
              }
              offersJson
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
            }
            offersJson.append(']');
            String payload =
                "{\"campaignId\":\""
                    + saved.id().value()
                    + "\",\"eventId\":\""
                    + saved.eventId()
                    + "\",\"name\":\""
                    + escapeJson(saved.name())
                    + "\",\"visibility\":\""
                    + saved.eligibilityPolicy().visibility().name()
                    + "\",\"eligibleCustomerGroupIds\":"
                    + groupsJson
                    + ",\"revision\":"
                    + saved.revision()
                    + ",\"admissionMode\":\""
                    + saved.admissionPolicy().mode().name()
                    + "\",\"startsAt\":\""
                    + saved.window().startsAt()
                    + "\",\"endsAt\":\""
                    + saved.window().endsAt()
                    + "\""
                    + (saved.admissionPolicy().queueOrderPolicy() != null
                        ? ",\"queueOrderPolicy\":\""
                            + saved.admissionPolicy().queueOrderPolicy().name()
                            + "\""
                        : "")
                    + (saved.admissionPolicy().prequeueOpensAt() != null
                        ? ",\"prequeueOpensAt\":\""
                            + saved.admissionPolicy().prequeueOpensAt()
                            + "\""
                        : "")
                    + ",\"permitTtlSeconds\":"
                    + saved.admissionPolicy().permitTtlSeconds()
                    + ",\"customerLimit\":"
                    + saved.purchasePolicy().customerLimit()
                    + ",\"offerCount\":"
                    + activeOfferCount
                    + ",\"offers\":"
                    + offersJson
                    + "}";
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "SalesCampaign",
                saved.id().value(),
                saved.version(),
                "PrepareCampaignAllocation",
                "SQS",
                "inventory.commands.fifo",
                "campaign:" + saved.id().value(),
                opId,
                opId,
                payload,
                now);
            if (controlled) {
              lifecyclePort.enqueueOutbox(
                  idGenerator.nextMessageId(),
                  "SalesCampaign",
                  saved.id().value(),
                  saved.version(),
                  "PrepareWaitingRoom",
                  "SQS",
                  "admission.commands.fifo",
                  "campaign:" + saved.id().value(),
                  opId,
                  opId,
                  payload,
                  now);
            }
          }
          return new ActivateCampaignResult(
              saved.id().value(),
              saved.status().name(),
              saved.revision(),
              opId,
              required,
              saved.updatedAt());
        });
  }

  private Map<UUID, CatalogPolicyLookupPort.PerformancePolicyCutoffs>
      resolvePerformanceCutoffsOutsideTx(UUID campaignId) {
    if (catalogPolicyLookup == null) {
      return Map.of();
    }
    return repository
        .findById(new CampaignId(campaignId))
        .map(
            campaign -> {
              Map<UUID, CatalogPolicyLookupPort.PerformancePolicyCutoffs> resolved =
                  new LinkedHashMap<>();
              for (var offer : campaign.offers()) {
                if (offer.status() == OfferStatus.ACTIVE
                    && !resolved.containsKey(offer.performanceId())) {
                  catalogPolicyLookup
                      .findPerformancePolicyCutoffs(offer.performanceId())
                      .ifPresent(c -> resolved.put(offer.performanceId(), c));
                }
              }
              return resolved;
            })
        .orElse(Map.of());
  }

  private static String escapeJson(String raw) {
    if (raw == null) {
      return "";
    }
    StringBuilder out = new StringBuilder(raw.length() + 8);
    for (int i = 0; i < raw.length(); i++) {
      char c = raw.charAt(i);
      switch (c) {
        case '\\' -> out.append("\\\\");
        case '"' -> out.append("\\\"");
        case '\n' -> out.append("\\n");
        case '\r' -> out.append("\\r");
        case '\t' -> out.append("\\t");
        default -> {
          if (c >= 0x20) {
            out.append(c);
          }
        }
      }
    }
    return out.toString();
  }
}
