package ticketing.inventoryreservation.modules.inventory.infrastructure.grpc;

import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.contracts.inventory.v1.EnumeratePerformanceReservationsRequest;
import ticketing.contracts.inventory.v1.EnumeratePerformanceReservationsResponse;
import ticketing.contracts.inventory.v1.ExportInventorySnapshotRequest;
import ticketing.contracts.inventory.v1.ExportInventorySnapshotResponse;
import ticketing.contracts.inventory.v1.GetCapacitySignalRequest;
import ticketing.contracts.inventory.v1.GetCapacitySignalResponse;
import ticketing.contracts.inventory.v1.GetPerformanceInventorySnapshotRequest;
import ticketing.contracts.inventory.v1.GetPerformanceInventorySnapshotResponse;
import ticketing.contracts.inventory.v1.GetReservationStatusRequest;
import ticketing.contracts.inventory.v1.GetReservationStatusResponse;
import ticketing.contracts.inventory.v1.InventoryInternalServiceGrpc;
import ticketing.contracts.inventory.v1.LaneCategoryAvailability;
import ticketing.contracts.inventory.v1.ManageGrantBindingRequest;
import ticketing.contracts.inventory.v1.ManageGrantBindingResponse;
import ticketing.contracts.inventory.v1.ReservedItem;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingResult;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.PeerLaneGatewayPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationLine;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Production typed Netty HTTP/2 gRPC server generated from {@code
 * contracts/grpc/proto/inventory/v1/inventory_internal.proto}.
 */
public final class InventoryGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(InventoryGrpcServer.class);
  public static final Metadata.Key<String> INTERNAL_TOKEN_HEADER =
      Metadata.Key.of("x-internal-service-token", Metadata.ASCII_STRING_MARSHALLER);

  private final String bindAddress;
  private final int port;
  private final String internalAuthToken;
  private final ManageGrantBindingHandler manageGrantBindingHandler;
  private final InventoryLaneEnginePort laneEngine;
  private final InventoryJournalStorePort journalStore;
  private final LaneOwnershipPort ownership;
  private final PeerLaneGatewayPort peerGateway;
  private final InventoryCapacitySignalAggregator capacityAggregator;
  private Server server;

  public InventoryGrpcServer(
      String bindAddress,
      int port,
      String internalAuthToken,
      ManageGrantBindingHandler manageGrantBindingHandler,
      InventoryLaneEnginePort laneEngine,
      InventoryJournalStorePort journalStore) {
    this(
        bindAddress,
        port,
        internalAuthToken,
        manageGrantBindingHandler,
        laneEngine,
        journalStore,
        null,
        null);
  }

  public InventoryGrpcServer(
      String bindAddress,
      int port,
      String internalAuthToken,
      ManageGrantBindingHandler manageGrantBindingHandler,
      InventoryLaneEnginePort laneEngine,
      InventoryJournalStorePort journalStore,
      LaneOwnershipPort ownership,
      PeerLaneGatewayPort peerGateway) {
    this.bindAddress =
        bindAddress != null && !bindAddress.isBlank() ? bindAddress.trim() : "127.0.0.1";
    this.port = port;
    this.internalAuthToken = internalAuthToken == null ? "" : internalAuthToken.trim();
    this.manageGrantBindingHandler =
        Objects.requireNonNull(manageGrantBindingHandler, "manageGrantBindingHandler required");
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.ownership = ownership;
    this.peerGateway = peerGateway;
    this.capacityAggregator =
        new InventoryCapacitySignalAggregator(
            this.laneEngine, this.journalStore, 512L, Clock.systemUTC());
  }

  @PostConstruct
  public void start() throws IOException {
    NettyServerBuilder builder =
        NettyServerBuilder.forAddress(new InetSocketAddress(bindAddress, port))
            .addService(new ServiceImpl());
    if (!internalAuthToken.isBlank()) {
      builder.intercept(new InternalTokenAuthInterceptor(internalAuthToken));
    }
    this.server = builder.build().start();
    LOGGER.info("InventoryGrpcServer listening on {}:{}", bindAddress, server.getPort());
  }

  @PreDestroy
  public void stop() {
    if (server != null) {
      server.shutdown();
    }
  }

  public int listeningPort() {
    return server == null ? port : server.getPort();
  }

  private static GetReservationStatusResponse toProtoReservation(ReservationSnapshot snap) {
    GetReservationStatusResponse.Builder b =
        GetReservationStatusResponse.newBuilder()
            .setReservationId(snap.reservationId().toString())
            .setOperationId(snap.operationId())
            .setCampaignId(snap.campaignId().toString())
            .setPerformanceId(snap.performanceId().toString())
            .setCustomerId(snap.customerId().toString())
            .setLaneId(snap.laneId())
            .setEpoch(snap.epoch())
            .setSequence(snap.sequence())
            .setStatus(snap.status().name())
            .setAcceptedAt(snap.acceptedAt().toString())
            .setCheckoutDeadline(snap.checkoutDeadline().toString());
    for (ReservationLine line : snap.lines()) {
      b.addLines(
          ReservedItem.newBuilder()
              .setOfferId(line.offerId().toString())
              .setCategoryId(line.categoryId().toString())
              .setQuantity(line.quantity())
              .setUnitPriceAmount(line.unitPriceMinorUnits())
              .setCurrency(line.currency())
              .setInventorySourceType(line.sourceType().name())
              .build());
    }
    return b.build();
  }

  private GetPerformanceInventorySnapshotResponse buildPerformanceSnapshot(UUID performanceId) {
    int laneCount = laneEngine.configuredLaneCount(performanceId);
    GetPerformanceInventorySnapshotResponse.Builder resp =
        GetPerformanceInventorySnapshotResponse.newBuilder()
            .setPerformanceId(performanceId.toString())
            .setLaneCount(laneCount);
    boolean fenced = false;
    long maxSeq = 0L;
    for (int laneId = 0; laneId < laneCount; laneId++) {
      LaneKey key = new LaneKey(performanceId, laneId);
      Optional<LaneStateSnapshot> snapOpt = laneEngine.snapshotLaneCompact(key);
      if (snapOpt.isEmpty()) {
        snapOpt = journalStore.findLatestCertifiedSnapshot(key);
      }
      if (snapOpt.isEmpty()) {
        continue;
      }
      LaneStateSnapshot snap = snapOpt.get();
      if (snap.state() != LaneLifecycleState.ACTIVE) {
        fenced = true;
      }
      maxSeq = Math.max(maxSeq, snap.sequence());
      for (CategoryBucket bucket : snap.categoryBuckets().values()) {
        LaneCategoryAvailability.Builder lb =
            LaneCategoryAvailability.newBuilder()
                .setLaneId(laneId)
                .setEpoch(snap.epoch())
                .setSequence(snap.sequence())
                .setCategoryId(bucket.categoryId().toString())
                .setGeneralAvailable(bucket.generalAvailable())
                .setHeldCount(bucket.held())
                .setSoldCount(bucket.sold())
                .setRetiredCount(bucket.retired())
                .setInTransitCount(bucket.inTransit());
        for (Map.Entry<UUID, Integer> e : bucket.dedicatedAvailableByOffer().entrySet()) {
          lb.putDedicatedAvailableByOffer(e.getKey().toString(), e.getValue());
        }
        for (Map.Entry<UUID, Integer> e : snap.remainingQuotaByOffer().entrySet()) {
          lb.putRemainingQuotaByOffer(e.getKey().toString(), e.getValue());
        }
        resp.addLaneBuckets(lb.build());
      }
    }
    resp.setFenced(fenced);
    resp.setSnapshotVersion(maxSeq);
    return resp.build();
  }

  private final class ServiceImpl
      extends InventoryInternalServiceGrpc.InventoryInternalServiceImplBase {
    @Override
    public void getReservationStatus(
        GetReservationStatusRequest request,
        StreamObserver<GetReservationStatusResponse> responseObserver) {
      try {
        UUID reservationId = UUID.fromString(request.getReservationId());
        Optional<ReservationSnapshot> snap = journalStore.findJournaledReservation(reservationId);
        if (snap.isEmpty()) {
          responseObserver.onError(
              Status.NOT_FOUND
                  .withDescription("Reservation not found: " + reservationId)
                  .asRuntimeException());
          return;
        }
        responseObserver.onNext(toProtoReservation(snap.get()));
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void getPerformanceInventorySnapshot(
        GetPerformanceInventorySnapshotRequest request,
        StreamObserver<GetPerformanceInventorySnapshotResponse> responseObserver) {
      try {
        UUID performanceId = UUID.fromString(request.getPerformanceId());
        responseObserver.onNext(buildPerformanceSnapshot(performanceId));
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void enumeratePerformanceReservations(
        EnumeratePerformanceReservationsRequest request,
        StreamObserver<EnumeratePerformanceReservationsResponse> responseObserver) {
      try {
        UUID performanceId = UUID.fromString(request.getPerformanceId());
        int pageSize = request.getPageSize() > 0 ? Math.min(request.getPageSize(), 500) : 100;
        String cursor = request.getCursor() == null ? "" : request.getCursor().trim();
        List<ReservationSnapshot> filtered =
            journalStore.enumeratePerformanceReservations(performanceId).stream()
                .sorted(Comparator.comparing(r -> r.reservationId().toString()))
                .filter(r -> cursor.isBlank() || r.reservationId().toString().compareTo(cursor) > 0)
                .toList();
        int count = Math.min(pageSize, filtered.size());
        List<ReservationSnapshot> page = filtered.subList(0, count);
        EnumeratePerformanceReservationsResponse.Builder resp =
            EnumeratePerformanceReservationsResponse.newBuilder();
        for (ReservationSnapshot snap : page) {
          resp.addReservations(toProtoReservation(snap));
        }
        if (filtered.size() > count && !page.isEmpty()) {
          resp.setNextCursor(page.getLast().reservationId().toString());
        }
        List<LaneLease> perfLeases =
            journalStore.listAllLeases().stream()
                .filter(l -> performanceId.equals(l.laneKey().performanceId()))
                .toList();
        boolean sealedComplete =
            !perfLeases.isEmpty()
                && perfLeases.stream().allMatch(l -> l.state() != LaneLifecycleState.ACTIVE);
        resp.setSealedComplete(sealedComplete);
        responseObserver.onNext(resp.build());
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void exportInventorySnapshot(
        ExportInventorySnapshotRequest request,
        StreamObserver<ExportInventorySnapshotResponse> responseObserver) {
      int pageSize = request.getPageSize() > 0 ? Math.min(request.getPageSize(), 500) : 100;
      String cursor = request.getCursor() == null ? "" : request.getCursor().trim();
      List<UUID> perfIds =
          journalStore.listAllLeases().stream()
              .map(l -> l.laneKey().performanceId())
              .distinct()
              .sorted(Comparator.comparing(UUID::toString))
              .filter(id -> cursor.isBlank() || id.toString().compareTo(cursor) > 0)
              .toList();
      int count = Math.min(pageSize, perfIds.size());
      List<UUID> page = perfIds.subList(0, count);
      ExportInventorySnapshotResponse.Builder resp = ExportInventorySnapshotResponse.newBuilder();
      long watermark = 0L;
      for (UUID perfId : page) {
        GetPerformanceInventorySnapshotResponse snap = buildPerformanceSnapshot(perfId);
        watermark = Math.max(watermark, snap.getSnapshotVersion());
        resp.addPerformances(snap);
      }
      if (perfIds.size() > count && !page.isEmpty()) {
        resp.setNextCursor(page.getLast().toString());
      }
      resp.setSnapshotWatermark(watermark);
      responseObserver.onNext(resp.build());
      responseObserver.onCompleted();
    }

    @Override
    public void manageGrantBinding(
        ManageGrantBindingRequest request,
        StreamObserver<ManageGrantBindingResponse> responseObserver) {
      try {
        UUID performanceId = UUID.fromString(request.getPerformanceId());
        int laneId = request.getLaneId();
        LaneKey laneKey = new LaneKey(performanceId, laneId);
        UUID customerId =
            request.getCustomerId() != null && !request.getCustomerId().isBlank()
                ? UUID.fromString(request.getCustomerId())
                : null;
        UUID campaignId =
            request.getCampaignId() != null && !request.getCampaignId().isBlank()
                ? UUID.fromString(request.getCampaignId())
                : null;
        Instant expiresAt =
            request.getExpiresAtEpochMs() > 0L
                ? Instant.ofEpochMilli(request.getExpiresAtEpochMs())
                : null;
        ManageGrantBindingCommand cmd =
            new ManageGrantBindingCommand(
                request.getOperationId(),
                performanceId,
                laneId,
                request.getRevoke(),
                request.getBindingKey(),
                customerId,
                campaignId,
                expiresAt);
        ManageGrantBindingResult res = dispatchGrantBinding(laneKey, cmd);
        Optional<LaneStateSnapshot> snap = laneEngine.snapshotLaneCompact(laneKey);
        responseObserver.onNext(
            ManageGrantBindingResponse.newBuilder()
                .setOperationId(res.operationId())
                .setPerformanceId(performanceId.toString())
                .setLaneId(laneId)
                .setOutcome(res.outcome())
                .setEpoch(snap.map(LaneStateSnapshot::epoch).orElse(0L))
                .setSequence(snap.map(LaneStateSnapshot::sequence).orElse(0L))
                .build());
        responseObserver.onCompleted();
      } catch (InventoryDomainException ex) {
        responseObserver.onError(
            Status.FAILED_PRECONDITION
                .withDescription(ex.code().name() + ":" + ex.getMessage())
                .asRuntimeException());
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void getCapacitySignal(
        GetCapacitySignalRequest request,
        StreamObserver<GetCapacitySignalResponse> responseObserver) {
      try {
        responseObserver.onNext(capacityAggregator.compute(request.getPerformanceIdsList()));
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    private ManageGrantBindingResult dispatchGrantBinding(
        LaneKey laneKey, ManageGrantBindingCommand cmd) {
      if (ownership != null && peerGateway != null) {
        Optional<LaneLease> leaseOpt = journalStore.findLeaseFresh(laneKey);
        if (leaseOpt.isPresent()) {
          LaneLease lease = leaseOpt.get();
          if (lease.state() == LaneLifecycleState.ACTIVE
              && !ownership.ownerInstanceId().equals(lease.ownerInstanceId())
              && !lease.ownerEndpoint().isBlank()
              && !lease.ownerEndpoint().equals(ownership.ownerEndpoint())) {
            PeerLaneGatewayPort.GrantBindingOutcome out =
                peerGateway.forwardManageGrantBinding(
                    lease.ownerEndpoint(),
                    new PeerLaneGatewayPort.GrantBindingPayload(
                        cmd.operationId(),
                        cmd.performanceId(),
                        cmd.laneId(),
                        cmd.revoke(),
                        cmd.bindingKey(),
                        cmd.customerId(),
                        cmd.campaignId(),
                        cmd.expiresAt()));
            return new ManageGrantBindingResult(out.operationId(), out.bindingKey(), out.outcome());
          }
        }
      }
      return manageGrantBindingHandler.execute(cmd);
    }
  }

  private static final class InternalTokenAuthInterceptor implements ServerInterceptor {
    private final byte[] expectedBytes;

    InternalTokenAuthInterceptor(String expectedToken) {
      this.expectedBytes = expectedToken.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
        ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
      String provided = headers.get(INTERNAL_TOKEN_HEADER);
      if (provided == null
          || !MessageDigest.isEqual(expectedBytes, provided.getBytes(StandardCharsets.UTF_8))) {
        call.close(
            Status.UNAUTHENTICATED.withDescription("Missing or invalid internal gRPC caller token"),
            new Metadata());
        return new ServerCall.Listener<>() {};
      }
      return next.startCall(call, headers);
    }
  }
}
