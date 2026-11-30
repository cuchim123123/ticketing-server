package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "campaign_offers")
public class CampaignOfferJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "campaign_id", nullable = false)
  private UUID campaignId;

  @Column(name = "performance_id", nullable = false)
  private UUID performanceId;

  @Column(name = "category_id", nullable = false)
  private UUID categoryId;

  @Column(name = "price_amount", nullable = false)
  private long priceAmount;

  @Column(name = "currency", nullable = false, length = 3)
  private String currency;

  @Column(name = "inventory_source_type", nullable = false, length = 16)
  private String inventorySourceType;

  @Column(name = "requested_allocation_quantity")
  private Integer requestedAllocationQuantity;

  @Column(name = "quantity_cap")
  private Integer quantityCap;

  @Column(name = "status", nullable = false, length = 16)
  private String status;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "created_at", nullable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected CampaignOfferJpaEntity() {}

  public CampaignOfferJpaEntity(
      UUID id,
      UUID campaignId,
      UUID performanceId,
      UUID categoryId,
      long priceAmount,
      String currency,
      String inventorySourceType,
      Integer requestedAllocationQuantity,
      Integer quantityCap,
      String status,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.id = id;
    this.campaignId = campaignId;
    this.performanceId = performanceId;
    this.categoryId = categoryId;
    this.priceAmount = priceAmount;
    this.currency = currency;
    this.inventorySourceType = inventorySourceType;
    this.requestedAllocationQuantity = requestedAllocationQuantity;
    this.quantityCap = quantityCap;
    this.status = status;
    this.version = version;
    this.createdAt = createdAt;
    this.updatedAt = updatedAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getCampaignId() {
    return campaignId;
  }

  public UUID getPerformanceId() {
    return performanceId;
  }

  public UUID getCategoryId() {
    return categoryId;
  }

  public long getPriceAmount() {
    return priceAmount;
  }

  public void setPriceAmount(long priceAmount) {
    this.priceAmount = priceAmount;
  }

  public String getCurrency() {
    return currency;
  }

  public void setCurrency(String currency) {
    this.currency = currency;
  }

  public String getInventorySourceType() {
    return inventorySourceType;
  }

  public void setInventorySourceType(String inventorySourceType) {
    this.inventorySourceType = inventorySourceType;
  }

  public Integer getRequestedAllocationQuantity() {
    return requestedAllocationQuantity;
  }

  public void setRequestedAllocationQuantity(Integer requestedAllocationQuantity) {
    this.requestedAllocationQuantity = requestedAllocationQuantity;
  }

  public Integer getQuantityCap() {
    return quantityCap;
  }

  public void setQuantityCap(Integer quantityCap) {
    this.quantityCap = quantityCap;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public long getVersion() {
    return version;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }

  public Instant getUpdatedAt() {
    return updatedAt;
  }

  public void setUpdatedAt(Instant updatedAt) {
    this.updatedAt = updatedAt;
  }
}
