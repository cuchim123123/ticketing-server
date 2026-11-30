package ticketing.campaign.modules.campaign.application.commands.configurecampaignoffer;

import java.time.Clock;
import java.util.Locale;
import java.util.Objects;
import ticketing.campaign.modules.campaign.application.exceptions.CampaignNotFoundException;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignIdGenerator;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.entities.CampaignOffer;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.InventorySource;
import ticketing.campaign.modules.campaign.domain.valueobjects.InventorySourceType;
import ticketing.campaign.modules.campaign.domain.valueobjects.Money;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferId;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

public final class ConfigureCampaignOfferHandler {
  private final SalesCampaignRepository repository;
  private final CampaignIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public ConfigureCampaignOfferHandler(
      SalesCampaignRepository repository,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ConfigureCampaignOfferResult handle(ConfigureCampaignOfferCommand cmd) {
    Objects.requireNonNull(cmd, "command required");
    CampaignId campaignId = new CampaignId(cmd.campaignId());
    InventorySourceType sourceType = parseSourceType(cmd.inventorySourceType());
    Money price = new Money(cmd.priceAmount(), cmd.currency());
    InventorySource source =
        new InventorySource(sourceType, cmd.requestedAllocationQuantity(), cmd.quantityCap());
    return transactions.execute(
        () -> {
          SalesCampaign campaign =
              repository
                  .findById(campaignId)
                  .orElseThrow(
                      () ->
                          new CampaignNotFoundException(
                              "Campaign not found: " + campaignId.value()));
          OfferId offerId = idGenerator.nextOfferId();
          campaign.configureOffer(
              offerId, cmd.performanceId(), cmd.categoryId(), price, source, clock.instant());
          SalesCampaign saved = repository.save(campaign);
          CampaignOffer persisted =
              saved.offers().stream()
                  .filter(o -> o.id().equals(offerId))
                  .findFirst()
                  .orElseThrow(() -> new IllegalStateException("Persisted offer missing"));
          return new ConfigureCampaignOfferResult(
              new CampaignOfferView(
                  persisted.id().value(),
                  saved.id().value(),
                  persisted.performanceId(),
                  persisted.categoryId(),
                  persisted.price().amountMinorUnits(),
                  persisted.price().currency(),
                  persisted.inventorySource().type().name(),
                  persisted.inventorySource().requestedAllocationQuantity(),
                  persisted.inventorySource().quantityCap(),
                  persisted.status().name(),
                  persisted.version(),
                  persisted.createdAt(),
                  persisted.updatedAt()));
        });
  }

  private static InventorySourceType parseSourceType(String raw) {
    if (raw == null || raw.isBlank()) {
      throw new CampaignDomainException("inventorySourceType is required");
    }
    try {
      return InventorySourceType.valueOf(raw.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException ex) {
      throw new CampaignDomainException("Invalid inventorySourceType: " + raw);
    }
  }
}
