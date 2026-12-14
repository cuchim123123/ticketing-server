package ticketing.campaign.modules.campaign.infrastructure.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import ticketing.campaign.modules.campaign.application.commands.deactivateperformanceoffers.DeactivatePerformanceOffersCommand;
import ticketing.campaign.modules.campaign.application.commands.deactivateperformanceoffers.DeactivatePerformanceOffersHandler;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignIdGenerator;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignLifecyclePort;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.entities.CampaignOffer;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionMode;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignStatus;
import ticketing.campaign.modules.campaign.domain.valueobjects.EligibilityPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.InventorySource;
import ticketing.campaign.modules.campaign.domain.valueobjects.InventorySourceType;
import ticketing.campaign.modules.campaign.domain.valueobjects.Money;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferId;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferStatus;
import ticketing.campaign.modules.campaign.domain.valueobjects.PurchasePolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.QueueOrderPolicy;
import ticketing.campaign.modules.campaign.domain.valueobjects.SalesWindow;
import ticketing.campaign.modules.campaign.domain.valueobjects.Visibility;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

final class CampaignPass3PartialCancelTest {
  private static final Instant NOW = Instant.parse("2027-01-10T10:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
  private static final TransactionRunner DIRECT_TX =
      new TransactionRunner() {
        @Override
        public <T> T execute(java.util.function.Supplier<T> work) {
          return work.get();
        }
      };

  @Test
  void aud22DeactivatesOnlyCancelledPerformanceOffersAndKeepsMultiPerformanceCampaignActive() {
    UUID campId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    UUID perfA = UUID.randomUUID();
    UUID perfB = UUID.randomUUID();

    CampaignOffer offerA =
        CampaignOffer.reconstitute(
            new OfferId(UUID.randomUUID()),
            perfA,
            UUID.randomUUID(),
            new Money(5000L, "USD"),
            new InventorySource(InventorySourceType.GENERAL, null, 100),
            OfferStatus.ACTIVE,
            1L,
            NOW.minusSeconds(3600),
            NOW.minusSeconds(3600));
    CampaignOffer offerB =
        CampaignOffer.reconstitute(
            new OfferId(UUID.randomUUID()),
            perfB,
            UUID.randomUUID(),
            new Money(6000L, "USD"),
            new InventorySource(InventorySourceType.GENERAL, null, 100),
            OfferStatus.ACTIVE,
            1L,
            NOW.minusSeconds(3600),
            NOW.minusSeconds(3600));

    SalesCampaign multiPerf =
        SalesCampaign.reconstitute(
            new CampaignId(campId),
            eventId,
            "World Tour Presale",
            new EligibilityPolicy(Visibility.PUBLIC, Set.of()),
            new SalesWindow(NOW.minusSeconds(600), NOW.plusSeconds(7200)),
            new AdmissionPolicy(
                AdmissionMode.CONTROLLED,
                QueueOrderPolicy.RANDOMIZED_PREQUEUE_THEN_FIFO,
                NOW.minusSeconds(1800),
                300),
            new PurchasePolicy(4),
            CampaignStatus.ACTIVE,
            1L,
            1L,
            NOW.minusSeconds(3600),
            NOW.minusSeconds(600),
            List.of(offerA, offerB));

    SalesCampaignRepository repo = mock(SalesCampaignRepository.class);
    CampaignLifecyclePort lifecycle = mock(CampaignLifecyclePort.class);
    CampaignIdGenerator idGen = mock(CampaignIdGenerator.class);
    when(idGen.nextMessageId()).thenAnswer(inv -> UUID.randomUUID());
    when(lifecycle.recordInboxOnce(any(), anyString(), any(), anyString(), any())).thenReturn(true);
    when(repo.findByIdForUpdate(new CampaignId(campId))).thenReturn(Optional.of(multiPerf));
    when(repo.save(any())).thenAnswer(inv -> inv.getArgument(0));

    DeactivatePerformanceOffersHandler handler =
        new DeactivatePerformanceOffersHandler(repo, lifecycle, idGen, DIRECT_TX, FIXED_CLOCK);

    // Cancel perfA -> offerA INACTIVE, offerB still ACTIVE, campaign remains ACTIVE!
    var res1 =
        handler.handle(
            new DeactivatePerformanceOffersCommand(
                perfA, Set.of(campId), "WEATHER", UUID.randomUUID(), UUID.randomUUID()));
    assertEquals(0, res1.campaignsClosed());
    assertEquals(1, res1.campaignsPartiallyDeactivated());
    assertEquals(CampaignStatus.ACTIVE, multiPerf.status());
    assertEquals(OfferStatus.INACTIVE, offerA.status());
    assertEquals(OfferStatus.ACTIVE, offerB.status());

    ArgumentCaptor<String> types1 = ArgumentCaptor.forClass(String.class);
    verify(lifecycle, times(2))
        .enqueueOutbox(
            any(),
            anyString(),
            any(),
            anyLong(),
            types1.capture(),
            anyString(),
            anyString(),
            anyString(),
            any(),
            any(),
            anyString(),
            any());
    assertFalse(types1.getAllValues().contains("CloseWaitingRoom"));
    assertTrue(types1.getAllValues().contains("CloseCampaignAllocation"));

    // Cancel perfB (last remaining active performance) -> campaign closes + CloseWaitingRoom
    // emitted!
    var res2 =
        handler.handle(
            new DeactivatePerformanceOffersCommand(
                perfB, Set.of(campId), "VENUE_CLOSED", UUID.randomUUID(), UUID.randomUUID()));
    assertEquals(1, res2.campaignsClosed());
    assertEquals(CampaignStatus.CLOSED, multiPerf.status());
    assertEquals(OfferStatus.INACTIVE, offerB.status());
  }
}
