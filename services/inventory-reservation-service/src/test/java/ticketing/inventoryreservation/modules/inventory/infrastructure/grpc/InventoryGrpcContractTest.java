package ticketing.inventoryreservation.modules.inventory.infrastructure.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import ticketing.contracts.inventory.v1.EnumeratePerformanceReservationsRequest;
import ticketing.contracts.inventory.v1.EnumeratePerformanceReservationsResponse;
import ticketing.contracts.inventory.v1.ExportInventorySnapshotRequest;
import ticketing.contracts.inventory.v1.ExportInventorySnapshotResponse;
import ticketing.contracts.inventory.v1.GetPerformanceInventorySnapshotRequest;
import ticketing.contracts.inventory.v1.GetPerformanceInventorySnapshotResponse;
import ticketing.contracts.inventory.v1.GetReservationStatusRequest;
import ticketing.contracts.inventory.v1.GetReservationStatusResponse;
import ticketing.contracts.inventory.v1.InventoryInternalServiceGrpc;
import ticketing.contracts.inventory.v1.ManageGrantBindingRequest;
import ticketing.contracts.inventory.v1.ManageGrantBindingResponse;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryResult;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneStateReconstructorPort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.LeaseOwnershipCoordinator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.publisher.OrderedLaneMutationPublisher;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.InMemoryFifoHandoffQueue;

final class InventoryGrpcContractTest {
  @Test
  void servesAllFiveGeneratedTypedProtobufRpcsWithAuthAndPagination() throws Exception {
    Instant now = Instant.parse("2027-01-10T10:00:00Z");
    Clock clock = Clock.fixed(now, ZoneOffset.UTC);
    ObjectMapper objectMapper = new ObjectMapper().findAndRegisterModules();
    Sha256HashAdapter hash = new Sha256HashAdapter();
    InMemoryLuaLaneEngine laneEngine = new InMemoryLuaLaneEngine(hash, objectMapper);
    InMemoryFifoHandoffQueue fifo = new InMemoryFifoHandoffQueue();
    InMemoryInventoryJournalStore journal = new InMemoryInventoryJournalStore(hash, objectMapper);
    LaneOwnershipPort ownership = new LeaseOwnershipCoordinator(journal, "test-node", "");
    OrderedLaneMutationPublisher publisher =
        new OrderedLaneMutationPublisher(laneEngine, fifo, ownership, hash, clock);
    InventoryIdGenerator idGen =
        new InventoryIdGenerator() {
          @Override
          public UUID nextId() {
            return UUID.randomUUID();
          }

          @Override
          public UUID deterministicUuid(String seed) {
            return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
          }
        };
    LaneStateReconstructorPort noopReconstructor =
        new LaneStateReconstructorPort() {
          @Override
          public LaneStateSnapshot reconstructAndVerify(
              LaneKey laneKey,
              long epoch,
              JournalCheckpoint sealedCheckpoint,
              Optional<LaneStateSnapshot> certifiedSnapshot,
              List<MutationBatch> journalBatches,
              Instant verifiedAt) {
            throw new UnsupportedOperationException();
          }

          @Override
          public LaneStateSnapshot applyBatchToSnapshot(
              Optional<LaneStateSnapshot> baseSnapshot, MutationBatch batch, Instant appliedAt) {
            throw new UnsupportedOperationException();
          }
        };

    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID custId = UUID.randomUUID();

    new InitializeInventoryHandler(laneEngine, publisher, ownership, 300, clock)
        .execute(new InitializeInventoryCommand("op-init", perfId, 1, Map.of(catId, 100)));
    new ConfigurePolicyHandler(laneEngine, publisher, ownership, clock)
        .execute(
            new ConfigurePolicyCommand(
                "op-policy",
                "ACTIVATE_POLICY",
                perfId,
                campId,
                new OfferPolicy(
                    offerId,
                    campId,
                    perfId,
                    catId,
                    1L,
                    12500L,
                    "USD",
                    InventorySourceType.GENERAL,
                    null,
                    now.minusSeconds(60),
                    now.plusSeconds(3600),
                    now.plusSeconds(3600),
                    now.plusSeconds(7200),
                    600,
                    4,
                    false,
                    true),
                null,
                null));

    ReserveInventoryResult held =
        new ReserveInventoryHandler(laneEngine, publisher, ownership, hash, idGen, clock)
            .execute(
                new ReserveInventoryCommand(
                    custId,
                    campId,
                    perfId,
                    "idem-grpc-1",
                    List.of(new RequestedItem(offerId, 1L, 2)),
                    now.plusSeconds(15),
                    null,
                    null));
    UUID resId = held.reservationId();

    new ProcessHandoffHandler(fifo, journal, noopReconstructor, idGen, clock)
        .execute(new ProcessHandoffCommand(32));

    ManageGrantBindingHandler bindingHandler =
        new ManageGrantBindingHandler(laneEngine, publisher, ownership, clock);
    InventoryGrpcServer server =
        new InventoryGrpcServer("127.0.0.1", 0, "inv-secret", bindingHandler, laneEngine, journal);
    server.start();
    ManagedChannel channel =
        NettyChannelBuilder.forAddress("127.0.0.1", server.listeningPort()).usePlaintext().build();
    try {
      InventoryInternalServiceGrpc.InventoryInternalServiceBlockingStub unauth =
          InventoryInternalServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(2, TimeUnit.SECONDS);
      StatusRuntimeException ex =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  unauth.getReservationStatus(
                      GetReservationStatusRequest.newBuilder()
                          .setReservationId(resId.toString())
                          .build()));
      assertEquals(Status.Code.UNAUTHENTICATED, ex.getStatus().getCode());

      Metadata headers = new Metadata();
      headers.put(InventoryGrpcServer.INTERNAL_TOKEN_HEADER, "inv-secret");
      InventoryInternalServiceGrpc.InventoryInternalServiceBlockingStub stub =
          InventoryInternalServiceGrpc.newBlockingStub(channel)
              .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
              .withDeadlineAfter(2, TimeUnit.SECONDS);

      GetReservationStatusResponse status =
          stub.getReservationStatus(
              GetReservationStatusRequest.newBuilder().setReservationId(resId.toString()).build());
      assertEquals("HELD", status.getStatus());
      assertEquals(1, status.getLinesCount());
      assertEquals(12500L, status.getLines(0).getUnitPriceAmount());
      assertEquals(2, status.getLines(0).getQuantity());

      GetPerformanceInventorySnapshotResponse perfSnap =
          stub.getPerformanceInventorySnapshot(
              GetPerformanceInventorySnapshotRequest.newBuilder()
                  .setPerformanceId(perfId.toString())
                  .build());
      assertEquals(1, perfSnap.getLaneCount());
      assertFalse(perfSnap.getFenced());
      assertEquals(1, perfSnap.getLaneBucketsCount());
      assertEquals(98, perfSnap.getLaneBuckets(0).getGeneralAvailable());
      assertEquals(2, perfSnap.getLaneBuckets(0).getHeldCount());

      EnumeratePerformanceReservationsResponse enumResp =
          stub.enumeratePerformanceReservations(
              EnumeratePerformanceReservationsRequest.newBuilder()
                  .setPerformanceId(perfId.toString())
                  .setPageSize(10)
                  .build());
      assertEquals(1, enumResp.getReservationsCount());
      assertFalse(enumResp.getSealedComplete());

      ExportInventorySnapshotResponse export =
          stub.exportInventorySnapshot(
              ExportInventorySnapshotRequest.newBuilder().setPageSize(10).build());
      assertEquals(1, export.getPerformancesCount());

      ManageGrantBindingResponse bindResp =
          stub.manageGrantBinding(
              ManageGrantBindingRequest.newBuilder()
                  .setOperationId("op-bind-1")
                  .setPerformanceId(perfId.toString())
                  .setLaneId(0)
                  .setRevoke(false)
                  .setBindingKey("grant:1:gen:1")
                  .build());
      assertTrue(
          "INSTALLED".equals(bindResp.getOutcome()) || "ACTIVE".equals(bindResp.getOutcome()));
      assertEquals(1L, bindResp.getEpoch());
    } finally {
      channel.shutdownNow();
      server.stop();
    }
  }
}
