package ticketing.admission.modules.waitingroom.infrastructure.grpc;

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
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.admission.modules.waitingroom.application.models.PublicRoomSnapshotView;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomReadPort;
import ticketing.contracts.admission.v1.AdmissionInternalServiceGrpc;
import ticketing.contracts.admission.v1.ExportAdmissionSnapshotRequest;
import ticketing.contracts.admission.v1.ExportAdmissionSnapshotResponse;
import ticketing.contracts.admission.v1.GetCampaignAdmissionSummaryRequest;
import ticketing.contracts.admission.v1.GetCampaignAdmissionSummaryResponse;
import ticketing.contracts.admission.v1.ResolveGrantBindingRequest;
import ticketing.contracts.admission.v1.ResolveGrantBindingResponse;

/**
 * Production typed Netty HTTP/2 gRPC server generated from {@code
 * contracts/grpc/proto/admission/v1/admission_internal.proto}.
 */
public final class AdmissionGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(AdmissionGrpcServer.class);
  public static final Metadata.Key<String> INTERNAL_TOKEN_HEADER =
      Metadata.Key.of("x-internal-service-token", Metadata.ASCII_STRING_MARSHALLER);

  private final String bindAddress;
  private final int port;
  private final String internalAuthToken;
  private final WaitingRoomReadPort readPort;
  private final Clock clock;
  private Server server;

  public AdmissionGrpcServer(
      String bindAddress,
      int port,
      String internalAuthToken,
      WaitingRoomReadPort readPort,
      Clock clock) {
    this.bindAddress =
        bindAddress != null && !bindAddress.isBlank() ? bindAddress.trim() : "127.0.0.1";
    this.port = port;
    this.internalAuthToken = internalAuthToken == null ? "" : internalAuthToken.trim();
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
    this.clock = Objects.requireNonNull(clock, "clock required");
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
    LOGGER.info("AdmissionGrpcServer listening on {}:{}", bindAddress, server.getPort());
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

  private static GetCampaignAdmissionSummaryResponse toProtoSummary(PublicRoomSnapshotView view) {
    return GetCampaignAdmissionSummaryResponse.newBuilder()
        .setCampaignId(view.campaignId().toString())
        .setRoomStatus(view.status())
        .setWaitingCount(view.waitingCount())
        .setActiveGrantsCount(view.activeGrantsCount())
        .setServedPosition(view.servedPosition())
        .setSnapshotVersion(view.servedPosition())
        .build();
  }

  private final class ServiceImpl
      extends AdmissionInternalServiceGrpc.AdmissionInternalServiceImplBase {
    @Override
    public void resolveGrantBinding(
        ResolveGrantBindingRequest request,
        StreamObserver<ResolveGrantBindingResponse> responseObserver) {
      try {
        UUID grantId = UUID.fromString(request.getGrantId());
        long generation = request.getBindingGeneration();
        Optional<WaitingRoomReadPort.GrantBindingResolutionView> resolved =
            readPort.findGrantBinding(grantId, generation);
        if (resolved.isEmpty()) {
          responseObserver.onError(
              Status.NOT_FOUND
                  .withDescription("Grant binding not found for grant=" + grantId)
                  .asRuntimeException());
          return;
        }
        WaitingRoomReadPort.GrantBindingResolutionView v = resolved.get();
        responseObserver.onNext(
            ResolveGrantBindingResponse.newBuilder()
                .setGrantId(v.grantId().toString())
                .setCampaignId(v.campaignId().toString())
                .setCustomerId(v.customerId().toString())
                .setPerformanceId(v.performanceId().toString())
                .setLaneId(v.laneId())
                .setBindingGeneration(v.bindingGeneration())
                .setBindingStatus(v.bindingStatus())
                .setGrantStatus(v.grantStatus())
                .setExpiresAt(v.expiresAt() == null ? "" : v.expiresAt().toString())
                .build());
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void getCampaignAdmissionSummary(
        GetCampaignAdmissionSummaryRequest request,
        StreamObserver<GetCampaignAdmissionSummaryResponse> responseObserver) {
      try {
        UUID campaignId = UUID.fromString(request.getCampaignId());
        Optional<PublicRoomSnapshotView> view =
            readPort.findPublicSnapshot(campaignId, clock.instant());
        if (view.isEmpty()) {
          responseObserver.onError(
              Status.NOT_FOUND
                  .withDescription("Waiting room not found: " + campaignId)
                  .asRuntimeException());
          return;
        }
        responseObserver.onNext(toProtoSummary(view.get()));
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void exportAdmissionSnapshot(
        ExportAdmissionSnapshotRequest request,
        StreamObserver<ExportAdmissionSnapshotResponse> responseObserver) {
      int pageSize = request.getPageSize() > 0 ? Math.min(request.getPageSize(), 500) : 100;
      String cursor = request.getCursor() == null ? "" : request.getCursor().trim();
      List<PublicRoomSnapshotView> filtered =
          readPort.listAllPublicSnapshots(clock.instant()).stream()
              .sorted(Comparator.comparing(r -> r.campaignId().toString()))
              .filter(r -> cursor.isBlank() || r.campaignId().toString().compareTo(cursor) > 0)
              .toList();
      int count = Math.min(pageSize, filtered.size());
      List<PublicRoomSnapshotView> page = filtered.subList(0, count);
      ExportAdmissionSnapshotResponse.Builder resp = ExportAdmissionSnapshotResponse.newBuilder();
      long watermark = 0L;
      for (PublicRoomSnapshotView r : page) {
        watermark = Math.max(watermark, r.servedPosition());
        resp.addRooms(toProtoSummary(r));
      }
      if (filtered.size() > count && !page.isEmpty()) {
        resp.setNextCursor(page.getLast().campaignId().toString());
      }
      resp.setSnapshotWatermark(watermark);
      responseObserver.onNext(resp.build());
      responseObserver.onCompleted();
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
