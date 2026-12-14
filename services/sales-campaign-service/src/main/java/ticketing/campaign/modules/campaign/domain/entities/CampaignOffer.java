package ticketing.campaign.modules.campaign.domain.entities;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.campaign.modules.campaign.domain.valueobjects.InventorySource;
import ticketing.campaign.modules.campaign.domain.valueobjects.Money;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferId;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferStatus;

public final class CampaignOffer {
  private final OfferId id;
  private final UUID performanceId;
  private final UUID categoryId;
  private Money price;
  private InventorySource inventorySource;
  private OfferStatus status;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;

  private CampaignOffer(
      OfferId id,
      UUID performanceId,
      UUID categoryId,
      Money price,
      InventorySource inventorySource,
      OfferStatus status,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.id = Objects.requireNonNull(id, "id required");
    this.performanceId = Objects.requireNonNull(performanceId, "performanceId required");
    this.categoryId = Objects.requireNonNull(categoryId, "categoryId required");
    this.price = Objects.requireNonNull(price, "price required");
    this.inventorySource = Objects.requireNonNull(inventorySource, "inventorySource required");
    this.status = Objects.requireNonNull(status, "status required");
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt required");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt required");
  }

  public static CampaignOffer createActive(
      OfferId id,
      UUID performanceId,
      UUID categoryId,
      Money price,
      InventorySource inventorySource,
      Instant now) {
    return new CampaignOffer(
        id, performanceId, categoryId, price, inventorySource, OfferStatus.ACTIVE, 0L, now, now);
  }

  public static CampaignOffer reconstitute(
      OfferId id,
      UUID performanceId,
      UUID categoryId,
      Money price,
      InventorySource inventorySource,
      OfferStatus status,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    return new CampaignOffer(
        id,
        performanceId,
        categoryId,
        price,
        inventorySource,
        status,
        version,
        createdAt,
        updatedAt);
  }

  public void amendDraft(
      Money newPrice, InventorySource newInventorySource, OfferStatus newStatus, Instant now) {
    if (newPrice != null) {
      this.price = newPrice;
    }
    if (newInventorySource != null) {
      this.inventorySource = newInventorySource;
    }
    if (newStatus != null) {
      this.status = newStatus;
    }
    this.updatedAt = Objects.requireNonNull(now, "now required");
  }

  public void adjustAllocation(InventorySource newInventorySource, Instant now) {
    this.inventorySource =
        Objects.requireNonNull(newInventorySource, "newInventorySource required");
    this.updatedAt = Objects.requireNonNull(now, "now required");
  }

  public boolean deactivate(Instant now) {
    Objects.requireNonNull(now, "now required");
    if (this.status == OfferStatus.INACTIVE) {
      return false;
    }
    this.status = OfferStatus.INACTIVE;
    this.updatedAt = now;
    return true;
  }

  public OfferId id() {
    return id;
  }

  public UUID performanceId() {
    return performanceId;
  }

  public UUID categoryId() {
    return categoryId;
  }

  public Money price() {
    return price;
  }

  public InventorySource inventorySource() {
    return inventorySource;
  }

  public OfferStatus status() {
    return status;
  }

  public long version() {
    return version;
  }

  public Instant createdAt() {
    return createdAt;
  }

  public Instant updatedAt() {
    return updatedAt;
  }
}
