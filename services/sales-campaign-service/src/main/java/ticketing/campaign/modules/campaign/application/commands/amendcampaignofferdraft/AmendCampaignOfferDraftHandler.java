package ticketing.campaign.modules.campaign.application.commands.amendcampaignofferdraft;

import java.time.Clock;
import java.util.Locale;
import java.util.Objects;
import ticketing.campaign.modules.campaign.application.exceptions.CampaignNotFoundException;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.entities.CampaignOffer;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;
import ticketing.campaign.modules.campaign.domain.valueobjects.InventorySource;
import ticketing.campaign.modules.campaign.domain.valueobjects.InventorySourceType;
import ticketing.campaign.modules.campaign.domain.valueobjects.Money;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferId;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferStatus;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

public final class AmendCampaignOfferDraftHandler {
  private final SalesCampaignRepository repository;
  private final TransactionRunner transactions;
  private final Clock clock;

  public AmendCampaignOfferDraftHandler(
      SalesCampaignRepository repository, TransactionRunner transactions, Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public AmendCampaignOfferDraftResult handle(AmendCampaignOfferDraftCommand cmd) {
    Objects.requireNonNull(cmd, "command required");
    OfferId offerId = new OfferId(cmd.offerId());
    return transactions.execute(
        () -> {
          SalesCampaign campaign =
              repository
                  .findByOfferId(offerId)
                  .orElseThrow(
                      () ->
                          new CampaignNotFoundException(
                              "Campaign offer not found: " + offerId.value()));
          CampaignOffer current =
              campaign.offers().stream()
                  .filter(o -> o.id().equals(offerId))
                  .findFirst()
                  .orElseThrow(
                      () ->
                          new CampaignNotFoundException(
                              "Campaign offer not found: " + offerId.value()));
          Money nextPrice =
              cmd.priceAmount() != null || cmd.currency() != null
                  ? new Money(
                      cmd.priceAmount() != null
                          ? cmd.priceAmount()
                          : current.price().amountMinorUnits(),
                      cmd.currency() != null ? cmd.currency() : current.price().currency())
                  : null;
          InventorySource nextSource = null;
          if (cmd.inventorySourceType() != null
              || cmd.requestedAllocationQuantity() != null
              || cmd.quantityCap() != null) {
            InventorySourceType type =
                cmd.inventorySourceType() != null
                    ? parseEnum(
                        InventorySourceType.class, cmd.inventorySourceType(), "inventorySourceType")
                    : current.inventorySource().type();
            Integer reqQty =
                type == InventorySourceType.GENERAL
                    ? null
                    : (cmd.requestedAllocationQuantity() != null
                        ? cmd.requestedAllocationQuantity()
                        : current.inventorySource().requestedAllocationQuantity());
            Integer cap =
                cmd.quantityCap() != null
                    ? cmd.quantityCap()
                    : current.inventorySource().quantityCap();
            nextSource = new InventorySource(type, reqQty, cap);
          }
          OfferStatus nextStatus =
              cmd.status() != null ? parseEnum(OfferStatus.class, cmd.status(), "status") : null;
          campaign.amendOfferDraft(offerId, nextPrice, nextSource, nextStatus, clock.instant());
          SalesCampaign saved = repository.save(campaign);
          CampaignOffer persisted =
              saved.offers().stream()
                  .filter(o -> o.id().equals(offerId))
                  .findFirst()
                  .orElseThrow(() -> new IllegalStateException("Persisted offer missing"));
          return new AmendCampaignOfferDraftResult(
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

  private static <E extends Enum<E>> E parseEnum(Class<E> type, String raw, String field) {
    try {
      return Enum.valueOf(type, raw.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException ex) {
      throw new CampaignDomainException("Invalid " + field + ": " + raw);
    }
  }
}
