package ticketing.campaign.modules.campaign.application.commands.createcampaign;

import java.time.Clock;
import java.util.Locale;
import java.util.Objects;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;
import ticketing.campaign.modules.campaign.application.models.SalesCampaignView;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignIdGenerator;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionMode;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.EligibilityPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.PurchasePolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.QueueOrderPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.SalesWindow;
import ticketing.campaign.modules.campaign.domain.valueobjects.Visibility;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

public final class CreateCampaignHandler {
  private final SalesCampaignRepository repository;
  private final CampaignIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public CreateCampaignHandler(
      SalesCampaignRepository repository,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public CreateCampaignResult handle(CreateCampaignCommand cmd) {
    Objects.requireNonNull(cmd, "command required");
    Visibility visibility =
        cmd.visibility() == null || cmd.visibility().isBlank()
            ? Visibility.PUBLIC
            : parseEnum(Visibility.class, cmd.visibility(), "visibility");
    EligibilityPolicy eligibility =
        new EligibilityPolicy(visibility, cmd.eligibleCustomerGroupIds());
    SalesWindow window = new SalesWindow(cmd.startsAt(), cmd.endsAt());
    AdmissionMode mode = parseEnum(AdmissionMode.class, cmd.admissionMode(), "admissionMode");
    QueueOrderPolicy queuePolicy =
        cmd.queueOrderPolicy() == null || cmd.queueOrderPolicy().isBlank()
            ? null
            : parseEnum(QueueOrderPolicy.class, cmd.queueOrderPolicy(), "queueOrderPolicy");
    int ttl =
        cmd.permitTtlSeconds() != null
            ? cmd.permitTtlSeconds()
            : AdmissionPolicy.DEFAULT_PERMIT_TTL_SECONDS;
    AdmissionPolicy admission = new AdmissionPolicy(mode, queuePolicy, cmd.prequeueOpensAt(), ttl);
    PurchasePolicy purchase = new PurchasePolicy(cmd.customerLimit());
    return transactions.execute(
        () -> {
          SalesCampaign saved =
              repository.save(
                  SalesCampaign.createDraft(
                      idGenerator.nextCampaignId(),
                      cmd.eventId(),
                      cmd.name(),
                      eligibility,
                      window,
                      admission,
                      purchase,
                      clock.instant()));
          return new CreateCampaignResult(toAdminView(saved));
        });
  }

  private static <E extends Enum<E>> E parseEnum(Class<E> type, String raw, String field) {
    if (raw == null || raw.isBlank()) {
      throw new CampaignDomainException(field + " is required");
    }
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
