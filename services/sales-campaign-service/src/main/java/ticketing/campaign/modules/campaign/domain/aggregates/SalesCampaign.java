package ticketing.campaign.modules.campaign.domain.aggregates;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import ticketing.campaign.modules.campaign.domain.entities.CampaignOffer;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignStatus;
import ticketing.campaign.modules.campaign.domain.valueobjects.EligibilityPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.InventorySource;
import ticketing.campaign.modules.campaign.domain.valueobjects.Money;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferId;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferStatus;
import ticketing.campaign.modules.campaign.domain.valueobjects.PurchasePolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.SalesWindow;

public final class SalesCampaign {
  private final CampaignId id;
  private final UUID eventId;
  private String name;
  private EligibilityPolicy eligibilityPolicy;
  private SalesWindow window;
  private AdmissionPolicy admissionPolicy;
  private PurchasePolicy purchasePolicy;
  private CampaignStatus status;
  private long revision;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;
  private final List<CampaignOffer> offers;

  private SalesCampaign(
      CampaignId id,
      UUID eventId,
      String name,
      EligibilityPolicy eligibilityPolicy,
      SalesWindow window,
      AdmissionPolicy admissionPolicy,
      PurchasePolicy purchasePolicy,
      CampaignStatus status,
      long revision,
      long version,
      Instant createdAt,
      Instant updatedAt,
      List<CampaignOffer> offers) {
    this.id = Objects.requireNonNull(id, "id required");
    this.eventId = Objects.requireNonNull(eventId, "eventId required");
    this.name = requireName(name);
    this.eligibilityPolicy =
        Objects.requireNonNull(eligibilityPolicy, "eligibilityPolicy required");
    this.window = Objects.requireNonNull(window, "window required");
    this.admissionPolicy = Objects.requireNonNull(admissionPolicy, "admissionPolicy required");
    this.admissionPolicy.validateAgainstWindow(this.window);
    this.purchasePolicy = Objects.requireNonNull(purchasePolicy, "purchasePolicy required");
    this.status = Objects.requireNonNull(status, "status required");
    this.revision = revision;
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt required");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt required");
    this.offers = new ArrayList<>(Objects.requireNonNull(offers, "offers required"));
  }

  public static SalesCampaign createDraft(
      CampaignId id,
      UUID eventId,
      String name,
      EligibilityPolicy eligibilityPolicy,
      SalesWindow window,
      AdmissionPolicy admissionPolicy,
      PurchasePolicy purchasePolicy,
      Instant now) {
    return new SalesCampaign(
        id,
        eventId,
        name,
        eligibilityPolicy,
        window,
        admissionPolicy,
        purchasePolicy,
        CampaignStatus.DRAFT,
        1L,
        0L,
        now,
        now,
        List.of());
  }

  public static SalesCampaign reconstitute(
      CampaignId id,
      UUID eventId,
      String name,
      EligibilityPolicy eligibilityPolicy,
      SalesWindow window,
      AdmissionPolicy admissionPolicy,
      PurchasePolicy purchasePolicy,
      CampaignStatus status,
      long revision,
      long version,
      Instant createdAt,
      Instant updatedAt,
      List<CampaignOffer> offers) {
    return new SalesCampaign(
        id,
        eventId,
        name,
        eligibilityPolicy,
        window,
        admissionPolicy,
        purchasePolicy,
        status,
        revision,
        version,
        createdAt,
        updatedAt,
        offers);
  }

  public void amendDraft(
      String newName,
      EligibilityPolicy newEligibility,
      SalesWindow newWindow,
      AdmissionPolicy newAdmission,
      PurchasePolicy newPurchasePolicy,
      Instant now) {
    requireDraft();
    SalesWindow effectiveWindow = newWindow != null ? newWindow : this.window;
    AdmissionPolicy effectiveAdmission = newAdmission != null ? newAdmission : this.admissionPolicy;
    effectiveAdmission.validateAgainstWindow(effectiveWindow);
    if (newName != null) {
      this.name = requireName(newName);
    }
    if (newEligibility != null) {
      this.eligibilityPolicy = newEligibility;
    }
    this.window = effectiveWindow;
    this.admissionPolicy = effectiveAdmission;
    if (newPurchasePolicy != null) {
      this.purchasePolicy = newPurchasePolicy;
    }
    this.revision = this.revision + 1L;
    this.updatedAt = Objects.requireNonNull(now, "now required");
  }

  public CampaignOffer configureOffer(
      OfferId offerId,
      UUID performanceId,
      UUID categoryId,
      Money price,
      InventorySource inventorySource,
      Instant now) {
    requireDraft();
    boolean duplicateTarget =
        offers.stream()
            .anyMatch(
                o -> o.performanceId().equals(performanceId) && o.categoryId().equals(categoryId));
    if (duplicateTarget) {
      throw new CampaignDomainException(
          "Campaign already contains an offer for performance "
              + performanceId
              + " and category "
              + categoryId);
    }
    validateConsistentCurrency(price, null);
    CampaignOffer created =
        CampaignOffer.createActive(offerId, performanceId, categoryId, price, inventorySource, now);
    offers.add(created);
    this.revision = this.revision + 1L;
    this.updatedAt = Objects.requireNonNull(now, "now required");
    return created;
  }

  public CampaignOffer amendOfferDraft(
      OfferId offerId,
      Money newPrice,
      InventorySource newInventorySource,
      OfferStatus newStatus,
      Instant now) {
    requireDraft();
    CampaignOffer target =
        offers.stream()
            .filter(o -> o.id().equals(offerId))
            .findFirst()
            .orElseThrow(
                () ->
                    new CampaignDomainException("Offer not found in campaign: " + offerId.value()));
    if (newPrice != null) {
      validateConsistentCurrency(newPrice, offerId);
    }
    target.amendDraft(newPrice, newInventorySource, newStatus, now);
    this.revision = this.revision + 1L;
    this.updatedAt = Objects.requireNonNull(now, "now required");
    return target;
  }

  public void beginActivation(Instant now) {
    Objects.requireNonNull(now, "now required");
    if (status == CampaignStatus.ACTIVATING || status == CampaignStatus.ACTIVE) {
      return;
    }
    if (status == CampaignStatus.CLOSED || status == CampaignStatus.CANCELLED) {
      throw new CampaignDomainException(
          "Closed or cancelled campaign cannot be reopened; current status is " + status);
    }
    boolean hasActiveOffer = offers.stream().anyMatch(o -> o.status() == OfferStatus.ACTIVE);
    if (!hasActiveOffer) {
      throw new CampaignDomainException(
          "Cannot activate campaign without at least one ACTIVE offer");
    }
    this.status = CampaignStatus.ACTIVATING;
    this.revision = this.revision + 1L;
    this.updatedAt = now;
  }

  public void completeActivation(long acknowledgedRevision, Instant now) {
    Objects.requireNonNull(now, "now required");
    if (status == CampaignStatus.ACTIVE && acknowledgedRevision == this.revision) {
      return;
    }
    if (status != CampaignStatus.ACTIVATING) {
      throw new CampaignDomainException(
          "Cannot complete campaign activation from status " + status);
    }
    if (acknowledgedRevision != this.revision) {
      throw new CampaignDomainException(
          "Activation revision mismatch: expected "
              + this.revision
              + " got "
              + acknowledgedRevision);
    }
    this.status = CampaignStatus.ACTIVE;
    this.updatedAt = now;
  }

  public void closeEarly(Instant now) {
    Objects.requireNonNull(now, "now required");
    if (status == CampaignStatus.CLOSED) {
      return;
    }
    if (status != CampaignStatus.ACTIVATING && status != CampaignStatus.ACTIVE) {
      throw new CampaignDomainException(
          "Only ACTIVATING or ACTIVE campaigns can be closed early; current status is " + status);
    }
    this.status = CampaignStatus.CLOSED;
    this.revision = this.revision + 1L;
    this.updatedAt = now;
  }

  /**
   * AUD-22: Deactivates ONLY offers targeting a cancelled performance, transitioning the campaign
   * to CLOSED strictly when zero ACTIVE offers remain for any other performance.
   */
  public List<UUID> deactivateOffersForPerformance(UUID performanceId, Instant now) {
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(now, "now required");
    List<UUID> deactivated = new ArrayList<>();
    for (CampaignOffer offer : offers) {
      if (offer.performanceId().equals(performanceId) && offer.deactivate(now)) {
        deactivated.add(offer.id().value());
      }
    }
    if (!deactivated.isEmpty()) {
      this.revision = this.revision + 1L;
      this.updatedAt = now;
    }
    boolean anyActiveRemaining = offers.stream().anyMatch(o -> o.status() == OfferStatus.ACTIVE);
    if (!anyActiveRemaining
        && (status == CampaignStatus.ACTIVATING || status == CampaignStatus.ACTIVE)) {
      this.status = CampaignStatus.CLOSED;
      if (deactivated.isEmpty()) {
        this.revision = this.revision + 1L;
        this.updatedAt = now;
      }
    }
    return List.copyOf(deactivated);
  }

  public CampaignOffer adjustOfferAllocation(
      OfferId offerId,
      Integer newRequestedAllocationQuantity,
      Integer newQuantityCap,
      int chargeableConsumption,
      Instant now) {
    Objects.requireNonNull(now, "now required");
    if (status != CampaignStatus.DRAFT && status != CampaignStatus.ACTIVE) {
      throw new CampaignDomainException(
          "Offer allocation can only be adjusted in DRAFT or ACTIVE status; current status is "
              + status);
    }
    if (chargeableConsumption < 0) {
      throw new CampaignDomainException("chargeableConsumption must be >= 0");
    }
    CampaignOffer target =
        offers.stream()
            .filter(o -> o.id().equals(offerId))
            .findFirst()
            .orElseThrow(
                () ->
                    new CampaignDomainException("Offer not found in campaign: " + offerId.value()));
    if (newRequestedAllocationQuantity != null
        && newRequestedAllocationQuantity < chargeableConsumption) {
      throw new CampaignDomainException(
          "Requested allocation "
              + newRequestedAllocationQuantity
              + " cannot be below chargeable consumption "
              + chargeableConsumption);
    }
    if (newQuantityCap != null && newQuantityCap < chargeableConsumption) {
      throw new CampaignDomainException(
          "Quantity cap "
              + newQuantityCap
              + " cannot be below chargeable consumption "
              + chargeableConsumption);
    }
    InventorySource updatedSource =
        new InventorySource(
            target.inventorySource().type(),
            newRequestedAllocationQuantity != null
                ? newRequestedAllocationQuantity
                : target.inventorySource().requestedAllocationQuantity(),
            newQuantityCap != null ? newQuantityCap : target.inventorySource().quantityCap());
    target.adjustAllocation(updatedSource, now);
    this.revision = this.revision + 1L;
    this.updatedAt = now;
    return target;
  }

  private void validateConsistentCurrency(Money candidatePrice, OfferId excludingOfferId) {
    offers.stream()
        .filter(o -> excludingOfferId == null || !o.id().equals(excludingOfferId))
        .findFirst()
        .ifPresent(
            existing -> {
              if (!existing.price().currency().equals(candidatePrice.currency())) {
                throw new CampaignDomainException(
                    "All offers within a campaign must share currency "
                        + existing.price().currency());
              }
            });
  }

  private void requireDraft() {
    if (status != CampaignStatus.DRAFT) {
      throw new CampaignDomainException(
          "Only DRAFT campaigns can be amended directly; current status is " + status);
    }
  }

  private static String requireName(String raw) {
    if (raw == null || raw.trim().isEmpty() || raw.trim().length() > 200) {
      throw new CampaignDomainException("Campaign name must be between 1 and 200 characters");
    }
    return raw.trim();
  }

  public CampaignId id() {
    return id;
  }

  public UUID eventId() {
    return eventId;
  }

  public String name() {
    return name;
  }

  public EligibilityPolicy eligibilityPolicy() {
    return eligibilityPolicy;
  }

  public SalesWindow window() {
    return window;
  }

  public AdmissionPolicy admissionPolicy() {
    return admissionPolicy;
  }

  public PurchasePolicy purchasePolicy() {
    return purchasePolicy;
  }

  public CampaignStatus status() {
    return status;
  }

  public long revision() {
    return revision;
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

  public List<CampaignOffer> offers() {
    return List.copyOf(offers);
  }
}
