package ticketing.campaign.modules.campaign.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionMode;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.EligibilityPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.InventorySource;
import ticketing.campaign.modules.campaign.domain.valueobjects.InventorySourceType;
import ticketing.campaign.modules.campaign.domain.valueobjects.Money;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferId;
import ticketing.campaign.modules.campaign.domain.valueobjects.PurchasePolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.QueueOrderPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.SalesWindow;
import ticketing.campaign.modules.campaign.domain.valueobjects.Visibility;

final class SalesCampaignDomainTest {
  @Test
  void enforcesRestrictedEligibilityAdmissionPoliciesAndInventorySourcing() {
    UUID fanClubGroup = UUID.randomUUID();

    assertThrows(
        CampaignDomainException.class,
        () -> new EligibilityPolicy(Visibility.RESTRICTED, Set.of()));
    assertThrows(
        CampaignDomainException.class,
        () -> new EligibilityPolicy(Visibility.PUBLIC, Set.of(fanClubGroup)));

    EligibilityPolicy restricted =
        new EligibilityPolicy(Visibility.RESTRICTED, Set.of(fanClubGroup));
    assertFalse(restricted.isVisibleTo(false, Set.of()));
    assertTrue(restricted.isVisibleTo(false, Set.of(fanClubGroup)));
    assertTrue(restricted.isVisibleTo(true, Set.of()));

    assertThrows(
        CampaignDomainException.class,
        () -> new InventorySource(InventorySourceType.GENERAL, 100, null));
    assertThrows(
        CampaignDomainException.class,
        () -> new InventorySource(InventorySourceType.DEDICATED, null, 50));
    assertThrows(
        CampaignDomainException.class,
        () -> new InventorySource(InventorySourceType.DEDICATED, 100, 150));

    Instant startsAt = Instant.parse("2026-12-01T10:00:00Z");
    Instant endsAt = Instant.parse("2026-12-05T10:00:00Z");
    SalesWindow window = new SalesWindow(startsAt, endsAt);

    AdmissionPolicy badPrequeue =
        new AdmissionPolicy(
            AdmissionMode.CONTROLLED,
            QueueOrderPolicy.RANDOMIZED_PREQUEUE_THEN_FIFO,
            startsAt,
            120);
    assertThrows(
        CampaignDomainException.class,
        () ->
            SalesCampaign.createDraft(
                new CampaignId(UUID.randomUUID()),
                UUID.randomUUID(),
                "Fan Presale",
                restricted,
                window,
                badPrequeue,
                new PurchasePolicy(4),
                Instant.parse("2026-11-01T00:00:00Z")));
  }

  @Test
  void enforcesUniqueOfferTargetAndConsistentMinorUnitCurrencyAcrossCampaign() {
    Instant now = Instant.parse("2026-11-01T00:00:00Z");
    SalesCampaign campaign =
        SalesCampaign.createDraft(
            new CampaignId(UUID.randomUUID()),
            UUID.randomUUID(),
            "Main Wave",
            new EligibilityPolicy(Visibility.PUBLIC, Set.of()),
            new SalesWindow(
                Instant.parse("2026-12-01T10:00:00Z"), Instant.parse("2026-12-05T10:00:00Z")),
            new AdmissionPolicy(AdmissionMode.DIRECT, null, null, 120),
            new PurchasePolicy(6),
            now);

    UUID perfId = UUID.randomUUID();
    UUID catGa = UUID.randomUUID();
    UUID catVip = UUID.randomUUID();
    campaign.configureOffer(
        new OfferId(UUID.randomUUID()),
        perfId,
        catGa,
        new Money(150000L, "VND"),
        new InventorySource(InventorySourceType.DEDICATED, 500, 400),
        now.plusSeconds(10));
    assertEquals(2L, campaign.revision());

    assertThrows(
        CampaignDomainException.class,
        () ->
            campaign.configureOffer(
                new OfferId(UUID.randomUUID()),
                perfId,
                catGa,
                new Money(150000L, "VND"),
                new InventorySource(InventorySourceType.GENERAL, null, null),
                now.plusSeconds(20)));

    assertThrows(
        CampaignDomainException.class,
        () ->
            campaign.configureOffer(
                new OfferId(UUID.randomUUID()),
                perfId,
                catVip,
                new Money(5000L, "USD"),
                new InventorySource(InventorySourceType.GENERAL, null, null),
                now.plusSeconds(20)));
  }
}
