package ticketing.admission.modules.waitingroom.infrastructure.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import ticketing.admission.modules.waitingroom.application.models.CustomerQueueStatusView;
import ticketing.admission.modules.waitingroom.application.models.PublicRoomSnapshotView;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomReadPort;
import ticketing.admission.modules.waitingroom.infrastructure.gateway.GrpcInventoryBindingGateway;
import ticketing.contracts.admission.v1.AdmissionInternalServiceGrpc;
import ticketing.contracts.admission.v1.ExportAdmissionSnapshotRequest;
import ticketing.contracts.admission.v1.ExportAdmissionSnapshotResponse;
import ticketing.contracts.admission.v1.GetCampaignAdmissionSummaryRequest;
import ticketing.contracts.admission.v1.GetCampaignAdmissionSummaryResponse;
import ticketing.contracts.admission.v1.ResolveGrantBindingRequest;
import ticketing.contracts.admission.v1.ResolveGrantBindingResponse;
import ticketing.contracts.inventory.v1.InventoryInternalServiceGrpc;
import ticketing.contracts.inventory.v1.ManageGrantBindingRequest;
import ticketing.contracts.inventory.v1.ManageGrantBindingResponse;

final class AdmissionGrpcContractTest {
  @Test
  void servesGeneratedTypedProtobufContractAndCallsTypedInventoryClient() throws Exception {
    UUID campaignId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    UUID grantId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    Instant now = Instant.parse("2027-01-10T10:00:00Z");

    PublicRoomSnapshotView snapshot =
        new PublicRoomSnapshotView(
            campaignId, "ADMITTING", true, 42L, 8L, 120L, now, now.plusSeconds(3600));
    WaitingRoomReadPort.GrantBindingResolutionView binding =
        new WaitingRoomReadPort.GrantBindingResolutionView(
            grantId,
            campaignId,
            customerId,
            perfId,
            3,
            2L,
            "ACTIVE",
            "ISSUED",
            now.plusSeconds(300));

    WaitingRoomReadPort readPort =
        new WaitingRoomReadPort() {
          @Override
          public Optional<PublicRoomSnapshotView> findPublicSnapshot(UUID cid, Instant t) {
            return campaignId.equals(cid) ? Optional.of(snapshot) : Optional.empty();
          }

          @Override
          public Optional<CustomerQueueStatusView> findCustomerStatus(
              UUID cid, UUID uid, Instant t) {
            return Optional.empty();
          }

          @Override
          public Optional<GrantBindingResolutionView> findGrantBinding(UUID gid, long gen) {
            return grantId.equals(gid) && (gen == 0L || gen == 2L)
                ? Optional.of(binding)
                : Optional.empty();
          }

          @Override
          public List<PublicRoomSnapshotView> listAllPublicSnapshots(Instant t) {
            return List.of(snapshot);
          }
        };

    AdmissionGrpcServer server =
        new AdmissionGrpcServer(
            "127.0.0.1", 0, "adm-secret", readPort, Clock.fixed(now, ZoneOffset.UTC));
    server.start();
    ManagedChannel channel =
        NettyChannelBuilder.forAddress("127.0.0.1", server.listeningPort()).usePlaintext().build();

    Server mockInventory =
        NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
            .addService(
                new InventoryInternalServiceGrpc.InventoryInternalServiceImplBase() {
                  @Override
                  public void manageGrantBinding(
                      ManageGrantBindingRequest request,
                      StreamObserver<ManageGrantBindingResponse> responseObserver) {
                    String outcome = request.getRevoke() ? "UNUSED_REVOKED" : "INSTALLED";
                    responseObserver.onNext(
                        ManageGrantBindingResponse.newBuilder()
                            .setOperationId(request.getOperationId())
                            .setPerformanceId(request.getPerformanceId())
                            .setLaneId(request.getLaneId())
                            .setOutcome(outcome)
                            .setEpoch(1L)
                            .setSequence(9L)
                            .build());
                    responseObserver.onCompleted();
                  }
                })
            .build()
            .start();
    GrpcInventoryBindingGateway gateway =
        new GrpcInventoryBindingGateway("127.0.0.1", mockInventory.getPort(), "");
    try {
      AdmissionInternalServiceGrpc.AdmissionInternalServiceBlockingStub unauth =
          AdmissionInternalServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(2, TimeUnit.SECONDS);
      StatusRuntimeException ex =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  unauth.resolveGrantBinding(
                      ResolveGrantBindingRequest.newBuilder()
                          .setGrantId(grantId.toString())
                          .setBindingGeneration(2L)
                          .build()));
      assertEquals(Status.Code.UNAUTHENTICATED, ex.getStatus().getCode());

      Metadata headers = new Metadata();
      headers.put(AdmissionGrpcServer.INTERNAL_TOKEN_HEADER, "adm-secret");
      AdmissionInternalServiceGrpc.AdmissionInternalServiceBlockingStub stub =
          AdmissionInternalServiceGrpc.newBlockingStub(channel)
              .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
              .withDeadlineAfter(2, TimeUnit.SECONDS);

      ResolveGrantBindingResponse resolved =
          stub.resolveGrantBinding(
              ResolveGrantBindingRequest.newBuilder()
                  .setGrantId(grantId.toString())
                  .setBindingGeneration(2L)
                  .build());
      assertEquals(3, resolved.getLaneId());
      assertEquals("ACTIVE", resolved.getBindingStatus());
      assertEquals(customerId.toString(), resolved.getCustomerId());

      GetCampaignAdmissionSummaryResponse summary =
          stub.getCampaignAdmissionSummary(
              GetCampaignAdmissionSummaryRequest.newBuilder()
                  .setCampaignId(campaignId.toString())
                  .build());
      assertEquals(42L, summary.getWaitingCount());
      assertEquals(8L, summary.getActiveGrantsCount());

      ExportAdmissionSnapshotResponse export =
          stub.exportAdmissionSnapshot(
              ExportAdmissionSnapshotRequest.newBuilder().setPageSize(10).build());
      assertEquals(1, export.getRoomsCount());
      assertEquals(120L, export.getSnapshotWatermark());

      assertTrue(gateway.installBinding(perfId, 3, "bind:1", "op-1"));
      assertEquals("UNUSED_REVOKED", gateway.revokeBinding(perfId, 3, "bind:1", "op-2"));
    } finally {
      gateway.close();
      mockInventory.shutdownNow();
      channel.shutdownNow();
      server.stop();
    }
  }
}
