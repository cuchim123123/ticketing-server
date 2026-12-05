package ticketing.catalog.modules.performance.infrastructure.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import ticketing.catalog.modules.performance.application.models.CatalogValidationView;
import ticketing.catalog.modules.performance.application.models.PerformanceView;
import ticketing.catalog.modules.performance.application.models.TicketCategoryView;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceReadPort;
import ticketing.contracts.catalog.v1.CatalogInternalServiceGrpc;
import ticketing.contracts.catalog.v1.ExportCatalogSnapshotRequest;
import ticketing.contracts.catalog.v1.ExportCatalogSnapshotResponse;
import ticketing.contracts.catalog.v1.GetPerformancePolicyRequest;
import ticketing.contracts.catalog.v1.GetPerformancePolicyResponse;
import ticketing.contracts.catalog.v1.ValidateReferencesRequest;
import ticketing.contracts.catalog.v1.ValidateReferencesResponse;

final class CatalogGrpcContractTest {
  @Test
  void servesGeneratedTypedProtobufContractWithAuthAndPagination() throws Exception {
    UUID eventId = UUID.randomUUID();
    UUID venueId = UUID.randomUUID();
    UUID perf1 = UUID.fromString("00000000-0000-0000-0000-000000000001");
    UUID perf2 = UUID.fromString("00000000-0000-0000-0000-000000000002");
    UUID catId = UUID.randomUUID();
    Instant base = Instant.parse("2027-01-10T18:00:00Z");

    PerformanceView view1 =
        new PerformanceView(
            perf1,
            eventId,
            venueId,
            base,
            base.plusSeconds(7200),
            base.minusSeconds(3600),
            base.minusSeconds(1800),
            base.plusSeconds(1800),
            true,
            base.minusSeconds(86400),
            "PUBLISHED",
            4L,
            base.minusSeconds(90000),
            base.minusSeconds(90000),
            List.of(
                new TicketCategoryView(catId, "VIP", "VIP Floor", 500, "ACTIVE", 2L, base, base)));
    PerformanceView view2 =
        new PerformanceView(
            perf2,
            eventId,
            venueId,
            base.plusSeconds(86400),
            base.plusSeconds(93600),
            base.plusSeconds(82800),
            base.plusSeconds(84600),
            base.plusSeconds(88200),
            false,
            null,
            "DRAFT",
            7L,
            base.minusSeconds(90000),
            base.minusSeconds(90000),
            List.of());

    PerformanceReadPort readPort =
        new PerformanceReadPort() {
          @Override
          public Optional<PerformanceView> findViewById(UUID performanceId) {
            if (perf1.equals(performanceId)) {
              return Optional.of(view1);
            }
            if (perf2.equals(performanceId)) {
              return Optional.of(view2);
            }
            return Optional.empty();
          }

          @Override
          public List<PerformanceView> listViewsByEventId(UUID eid) {
            return List.of(view1, view2);
          }

          @Override
          public Optional<CatalogValidationView> validateTarget(UUID pid, UUID cid) {
            return Optional.empty();
          }

          @Override
          public List<PerformanceView> listAllViews() {
            return List.of(view1, view2);
          }
        };

    CatalogGrpcServer server = new CatalogGrpcServer("127.0.0.1", 0, "catalog-secret", readPort);
    server.start();
    ManagedChannel channel =
        NettyChannelBuilder.forAddress("127.0.0.1", server.listeningPort()).usePlaintext().build();
    try {
      CatalogInternalServiceGrpc.CatalogInternalServiceBlockingStub unauthStub =
          CatalogInternalServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(2, TimeUnit.SECONDS);
      StatusRuntimeException unauth =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  unauthStub.getPerformancePolicy(
                      GetPerformancePolicyRequest.newBuilder()
                          .setPerformanceId(perf1.toString())
                          .build()));
      assertEquals(Status.Code.UNAUTHENTICATED, unauth.getStatus().getCode());

      Metadata headers = new Metadata();
      headers.put(CatalogGrpcServer.INTERNAL_TOKEN_HEADER, "catalog-secret");
      CatalogInternalServiceGrpc.CatalogInternalServiceBlockingStub stub =
          CatalogInternalServiceGrpc.newBlockingStub(channel)
              .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
              .withDeadlineAfter(2, TimeUnit.SECONDS);

      ValidateReferencesResponse valid =
          stub.validateEventPerformanceCategory(
              ValidateReferencesRequest.newBuilder()
                  .setEventId(eventId.toString())
                  .setPerformanceId(perf1.toString())
                  .setCategoryId(catId.toString())
                  .build());
      assertTrue(valid.getValid());
      assertEquals(500, valid.getConfiguredCapacity());
      assertEquals(4L, valid.getPerformanceVersion());

      ValidateReferencesResponse mismatch =
          stub.validateEventPerformanceCategory(
              ValidateReferencesRequest.newBuilder()
                  .setEventId(UUID.randomUUID().toString())
                  .setPerformanceId(perf1.toString())
                  .setCategoryId(catId.toString())
                  .build());
      assertFalse(mismatch.getValid());
      assertEquals("EVENT_MISMATCH", mismatch.getRejectionReason());

      GetPerformancePolicyResponse policy =
          stub.getPerformancePolicy(
              GetPerformancePolicyRequest.newBuilder().setPerformanceId(perf1.toString()).build());
      assertEquals(1, policy.getCategoriesCount());
      assertEquals("VIP", policy.getCategories(0).getCode());

      ExportCatalogSnapshotResponse page1 =
          stub.exportCatalogSnapshot(
              ExportCatalogSnapshotRequest.newBuilder().setPageSize(1).build());
      assertEquals(1, page1.getPerformancesCount());
      assertEquals(perf1.toString(), page1.getNextCursor());

      ExportCatalogSnapshotResponse page2 =
          stub.exportCatalogSnapshot(
              ExportCatalogSnapshotRequest.newBuilder()
                  .setPageSize(10)
                  .setCursor(page1.getNextCursor())
                  .build());
      assertEquals(1, page2.getPerformancesCount());
      assertEquals("", page2.getNextCursor());
      assertEquals(7L, page2.getSnapshotWatermark());
    } finally {
      channel.shutdownNow();
      server.stop();
    }
  }
}
