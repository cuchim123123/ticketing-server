package ticketing.campaign.modules.campaign.infrastructure.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;
import ticketing.campaign.modules.campaign.application.models.SalesCampaignView;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignReadPort;
import ticketing.contracts.campaign.v1.CampaignInternalServiceGrpc;
import ticketing.contracts.campaign.v1.ExportCampaignSnapshotRequest;
import ticketing.contracts.campaign.v1.ExportCampaignSnapshotResponse;
import ticketing.contracts.campaign.v1.GetEffectiveCampaignRequest;
import ticketing.contracts.campaign.v1.GetEffectiveCampaignResponse;
import ticketing.contracts.campaign.v1.ListEffectivePerformanceOffersRequest;
import ticketing.contracts.campaign.v1.ListEffectivePerformanceOffersResponse;
import ticketing.contracts.catalog.v1.CatalogInternalServiceGrpc;
import ticketing.contracts.catalog.v1.ValidateReferencesRequest;
import ticketing.contracts.catalog.v1.ValidateReferencesResponse;

final class CampaignGrpcContractTest {
  @Test
  void servesGeneratedTypedProtobufContractAndCallsTypedCatalogClient() throws Exception {
    UUID campaignId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID groupId = UUID.randomUUID();
    Instant now = Instant.parse("2027-01-10T10:00:00Z");

    CampaignOfferView offer =
        new CampaignOfferView(
            offerId,
            campaignId,
            perfId,
            catId,
            15000L,
            "USD",
            "GENERAL_POOL",
            null,
            100,
            "ACTIVE",
            2L,
            now,
            now);
    SalesCampaignView campaign =
        new SalesCampaignView(
            campaignId,
            eventId,
            "Presale",
            "RESTRICTED",
            Set.of(groupId),
            now,
            now.plusSeconds(3600),
            "QUEUE_REQUIRED",
            "RANDOMIZED_PREQUEUE",
            now.minusSeconds(1800),
            300,
            4,
            "ACTIVE",
            5L,
            5L,
            now,
            now,
            List.of(offer));

    CampaignReadPort readPort =
        new CampaignReadPort() {
          @Override
          public Optional<SalesCampaignView> findVisibleCampaignById(
              UUID id, boolean isOrganizerAdmin, Set<UUID> callerGroupIds) {
            return campaignId.equals(id) ? Optional.of(campaign) : Optional.empty();
          }

          @Override
          public List<SalesCampaignView> listVisibleByEventId(
              UUID eid, boolean isOrganizerAdmin, Set<UUID> callerGroupIds) {
            return List.of(campaign);
          }

          @Override
          public Optional<List<CampaignOfferView>> findVisibleOffersByCampaignId(
              UUID id, boolean isOrganizerAdmin, Set<UUID> callerGroupIds) {
            return campaignId.equals(id) ? Optional.of(List.of(offer)) : Optional.empty();
          }

          @Override
          public List<SalesCampaignView> listAllCampaignViews() {
            return List.of(campaign);
          }

          @Override
          public List<CampaignOfferView> listEffectiveOffersByPerformanceId(UUID pid) {
            return perfId.equals(pid) ? List.of(offer) : List.of();
          }
        };

    CampaignGrpcServer server = new CampaignGrpcServer("127.0.0.1", 0, "camp-secret", readPort);
    server.start();
    ManagedChannel channel =
        NettyChannelBuilder.forAddress("127.0.0.1", server.listeningPort()).usePlaintext().build();

    Server mockCatalog =
        NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
            .addService(
                new CatalogInternalServiceGrpc.CatalogInternalServiceImplBase() {
                  @Override
                  public void validateEventPerformanceCategory(
                      ValidateReferencesRequest request,
                      StreamObserver<ValidateReferencesResponse> responseObserver) {
                    boolean ok =
                        perfId.toString().equals(request.getPerformanceId())
                            && catId.toString().equals(request.getCategoryId());
                    responseObserver.onNext(
                        ValidateReferencesResponse.newBuilder()
                            .setValid(ok)
                            .setPerformanceStatus("PUBLISHED")
                            .setConfiguredCapacity(200)
                            .setPerformanceVersion(3L)
                            .build());
                    responseObserver.onCompleted();
                  }
                })
            .build()
            .start();
    GrpcCatalogReferenceClient catalogClient =
        new GrpcCatalogReferenceClient("127.0.0.1", mockCatalog.getPort(), "");
    try {
      CampaignInternalServiceGrpc.CampaignInternalServiceBlockingStub unauth =
          CampaignInternalServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(2, TimeUnit.SECONDS);
      StatusRuntimeException ex =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  unauth.getEffectiveCampaign(
                      GetEffectiveCampaignRequest.newBuilder()
                          .setCampaignId(campaignId.toString())
                          .build()));
      assertEquals(Status.Code.UNAUTHENTICATED, ex.getStatus().getCode());

      Metadata headers = new Metadata();
      headers.put(CampaignGrpcServer.INTERNAL_TOKEN_HEADER, "camp-secret");
      CampaignInternalServiceGrpc.CampaignInternalServiceBlockingStub stub =
          CampaignInternalServiceGrpc.newBlockingStub(channel)
              .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
              .withDeadlineAfter(2, TimeUnit.SECONDS);

      GetEffectiveCampaignResponse effective =
          stub.getEffectiveCampaign(
              GetEffectiveCampaignRequest.newBuilder()
                  .setCampaignId(campaignId.toString())
                  .build());
      assertEquals("Presale", effective.getName());
      assertEquals(5L, effective.getEffectiveRevision());
      assertEquals(1, effective.getOffersCount());
      assertEquals(15000L, effective.getOffers(0).getPriceAmount());

      ListEffectivePerformanceOffersResponse perfOffers =
          stub.listEffectivePerformanceOffers(
              ListEffectivePerformanceOffersRequest.newBuilder()
                  .setPerformanceId(perfId.toString())
                  .build());
      assertEquals(1, perfOffers.getOffersCount());

      ExportCampaignSnapshotResponse snap =
          stub.exportCampaignSnapshot(
              ExportCampaignSnapshotRequest.newBuilder().setPageSize(10).build());
      assertEquals(1, snap.getCampaignsCount());
      assertEquals(5L, snap.getSnapshotWatermark());

      assertTrue(catalogClient.validatePublishedCategory(eventId, perfId, catId));
      assertFalse(catalogClient.validatePublishedCategory(eventId, perfId, UUID.randomUUID()));
    } finally {
      catalogClient.close();
      mockCatalog.shutdownNow();
      channel.shutdownNow();
      server.stop();
    }
  }
}
