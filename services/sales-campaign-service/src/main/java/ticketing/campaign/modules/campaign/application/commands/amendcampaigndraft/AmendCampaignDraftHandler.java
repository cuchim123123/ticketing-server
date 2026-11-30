package ticketing.campaign.modules.campaign.application.commands.amendcampaigndraft;

import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import ticketing.campaign.modules.campaign.application.exceptions.CampaignNotFoundException;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;
import ticketing.campaign.modules.campaign.application.models.SalesCampaignView;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionMode;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.EligibilityPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.PurchasePolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.QueueOrderPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.SalesWindow;
import ticketing.campaign.modules.campaign.domain.valueobjects.Visibility;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

public final class AmendCampaignDraftHandler {
  private final SalesCampaignRepository repository;
  private final TransactionRunner transactions;
  private final Clock clock;

  public AmendCampaignDraftHandler(
      SalesCampaignRepository repository, TransactionRunner transactions, Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public AmendCampaignDraftResult handle(AmendCampaignDraftCommand cmd) {
    Objects.requireNonNull(cmd, "command required");
    CampaignId id = new CampaignId(cmd.campaignId());
    return transactions.execute(
        () -> {
          SalesCampaign campaign =
              repository
                  .findById(id)
                  .orElseThrow(
                      () -> new CampaignNotFoundException("Campaign not found: " + id.value()));
          Visibility nextVis =
              cmd.visibility() != null
                  ? parseEnum(Visibility.class, cmd.visibility(), "visibility")
                  : campaign.eligibilityPolicy().visibility();
          Set<UUID> nextGroups =
              cmd.eligibleCustomerGroupIds() != null
                  ? cmd.eligibleCustomerGroupIds()
                  : (nextVis == Visibility.PUBLIC
                      ? Set.of()
                      : campaign.eligibilityPolicy().eligibleCustomerGroupIds());
          EligibilityPolicy nextEligibility = new EligibilityPolicy(nextVis, nextGroups);

          SalesWindow nextWindow =
              new SalesWindow(
                  cmd.startsAt() != null ? cmd.startsAt() : campaign.window().startsAt(),
                  cmd.endsAt() != null ? cmd.endsAt() : campaign.window().endsAt());

          AdmissionMode nextMode =
              cmd.admissionMode() != null
                  ? parseEnum(AdmissionMode.class, cmd.admissionMode(), "admissionMode")
                  : campaign.admissionPolicy().mode();
          QueueOrderPolicy nextQueue =
              nextMode == AdmissionMode.DIRECT
                  ? null
                  : (cmd.queueOrderPolicy() != null
                      ? parseEnum(
                          QueueOrderPolicy.class, cmd.queueOrderPolicy(), "queueOrderPolicy")
                      : campaign.admissionPolicy().queueOrderPolicy());
          Instant nextPrequeue =
              nextMode == AdmissionMode.DIRECT
                  ? null
                  : (cmd.prequeueOpensAt() != null
                      ? cmd.prequeueOpensAt()
                      : campaign.admissionPolicy().prequeueOpensAt());
          int nextTtl =
              cmd.permitTtlSeconds() != null
                  ? cmd.permitTtlSeconds()
                  : campaign.admissionPolicy().permitTtlSeconds();
          AdmissionPolicy nextAdmission =
              new AdmissionPolicy(nextMode, nextQueue, nextPrequeue, nextTtl);

          PurchasePolicy nextPurchase =
              cmd.customerLimit() != null
                  ? new PurchasePolicy(cmd.customerLimit())
                  : campaign.purchasePolicy();

          campaign.amendDraft(
              cmd.name(),
              nextEligibility,
              nextWindow,
              nextAdmission,
              nextPurchase,
              clock.instant());
          SalesCampaign saved = repository.save(campaign);
          return new AmendCampaignDraftResult(toAdminView(saved));
        });
  }

  private static <E extends Enum<E>> E parseEnum(Class<E> type, String raw, String field) {
    try {
      return Enum.valueOf(type, raw.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException ex) {
      throw new CampaignDomainException("Invalid " + field + ": " + raw);
    }
  }

  private static SalesCampaignView toAdminView(SalesCampaign c) {
    var offers =
        c.offers().stream()
            .map(
                o ->
                    new CampaignOfferView(
                        o.id().value(),
                        c.id().value(),
                        o.performanceId(),
                        o.categoryId(),
                        o.price().amountMinorUnits(),
                        o.price().currency(),
                        o.inventorySource().type().name(),
                        o.inventorySource().requestedAllocationQuantity(),
                        o.inventorySource().quantityCap(),
                        o.status().name(),
                        o.version(),
                        o.createdAt(),
                        o.updatedAt()))
            .toList();
    return new SalesCampaignView(
        c.id().value(),
        c.eventId(),
        c.name(),
        c.eligibilityPolicy().visibility().name(),
        c.eligibilityPolicy().eligibleCustomerGroupIds(),
        c.window().startsAt(),
        c.window().endsAt(),
        c.admissionPolicy().mode().name(),
        c.admissionPolicy().queueOrderPolicy() == null
            ? null
            : c.admissionPolicy().queueOrderPolicy().name(),
        c.admissionPolicy().prequeueOpensAt(),
        c.admissionPolicy().permitTtlSeconds(),
        c.purchasePolicy().customerLimit(),
        c.status().name(),
        c.revision(),
        c.version(),
        c.createdAt(),
        c.updatedAt(),
        offers);
  }
}
