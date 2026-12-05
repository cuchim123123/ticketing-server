package ticketing.catalog.modules.performance.infrastructure.grpc;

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
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.catalog.modules.performance.application.models.PerformanceView;
import ticketing.catalog.modules.performance.application.models.TicketCategoryView;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceReadPort;
import ticketing.contracts.catalog.v1.CatalogInternalServiceGrpc;
import ticketing.contracts.catalog.v1.CategorySummary;
import ticketing.contracts.catalog.v1.ExportCatalogSnapshotRequest;
import ticketing.contracts.catalog.v1.ExportCatalogSnapshotResponse;
import ticketing.contracts.catalog.v1.GetPerformancePolicyRequest;
import ticketing.contracts.catalog.v1.GetPerformancePolicyResponse;
import ticketing.contracts.catalog.v1.ValidateReferencesRequest;
import ticketing.contracts.catalog.v1.ValidateReferencesResponse;

/**
 * Production typed Netty HTTP/2 gRPC server generated from {@code
 * contracts/grpc/proto/catalog/v1/catalog_internal.proto}.
 */
public final class CatalogGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(CatalogGrpcServer.class);
  public static final Metadata.Key<String> INTERNAL_TOKEN_HEADER =
      Metadata.Key.of("x-internal-service-token", Metadata.ASCII_STRING_MARSHALLER);

  private final String bindAddress;
  private final int port;
  private final String internalAuthToken;
  private final PerformanceReadPort performanceReadPort;
  private Server server;

  public CatalogGrpcServer(
      String bindAddress,
      int port,
      String internalAuthToken,
      PerformanceReadPort performanceReadPort) {
    this.bindAddress =
        bindAddress != null && !bindAddress.isBlank() ? bindAddress.trim() : "127.0.0.1";
    this.port = port;
    this.internalAuthToken = internalAuthToken == null ? "" : internalAuthToken.trim();
    this.performanceReadPort =
        Objects.requireNonNull(performanceReadPort, "performanceReadPort required");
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
    LOGGER.info("CatalogGrpcServer listening on {}:{}", bindAddress, server.getPort());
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

  private static GetPerformancePolicyResponse toProtoPolicy(PerformanceView view) {
    GetPerformancePolicyResponse.Builder b =
        GetPerformancePolicyResponse.newBuilder()
            .setPerformanceId(view.performanceId().toString())
            .setEventId(view.eventId().toString())
            .setVenueId(view.venueId().toString())
            .setStartsAt(view.startsAt().toString())
            .setEndsAt(view.endsAt().toString())
            .setLastSellableAt(view.lastSellableAt().toString())
            .setCheckInOpensAt(view.checkInOpensAt().toString())
            .setCheckInClosesAt(view.checkInClosesAt().toString())
            .setCancellationEnabled(view.cancellationEnabled())
            .setCancellationDeadline(
                view.cancellationDeadline() == null ? "" : view.cancellationDeadline().toString())
            .setStatus(view.status())
            .setVersion(view.version());
    for (TicketCategoryView cat : view.categories()) {
      b.addCategories(
          CategorySummary.newBuilder()
              .setCategoryId(cat.categoryId().toString())
              .setCode(cat.code())
              .setName(cat.name())
              .setConfiguredCapacity(cat.configuredCapacity())
              .setStatus(cat.status())
              .build());
    }
    return b.build();
  }

  private final class ServiceImpl
      extends CatalogInternalServiceGrpc.CatalogInternalServiceImplBase {
    @Override
    public void validateEventPerformanceCategory(
        ValidateReferencesRequest request,
        StreamObserver<ValidateReferencesResponse> responseObserver) {
      try {
        UUID perfId = UUID.fromString(request.getPerformanceId());
        UUID catId = UUID.fromString(request.getCategoryId());
        UUID expectedEventId =
            request.getEventId().isBlank() ? null : UUID.fromString(request.getEventId());

        Optional<PerformanceView> perfOpt = performanceReadPort.findViewById(perfId);
        if (perfOpt.isEmpty()) {
          responseObserver.onNext(
              ValidateReferencesResponse.newBuilder()
                  .setValid(false)
                  .setRejectionReason("PERFORMANCE_NOT_FOUND")
                  .build());
          responseObserver.onCompleted();
          return;
        }
        PerformanceView perf = perfOpt.get();
        if (expectedEventId != null && !expectedEventId.equals(perf.eventId())) {
          responseObserver.onNext(
              ValidateReferencesResponse.newBuilder()
                  .setValid(false)
                  .setPerformanceStatus(perf.status())
                  .setPerformanceVersion(perf.version())
                  .setRejectionReason("EVENT_MISMATCH")
                  .build());
          responseObserver.onCompleted();
          return;
        }
        Optional<TicketCategoryView> catOpt =
            perf.categories().stream().filter(c -> c.categoryId().equals(catId)).findFirst();
        if (catOpt.isEmpty()) {
          responseObserver.onNext(
              ValidateReferencesResponse.newBuilder()
                  .setValid(false)
                  .setPerformanceStatus(perf.status())
                  .setPerformanceVersion(perf.version())
                  .setRejectionReason("CATEGORY_NOT_FOUND")
                  .build());
          responseObserver.onCompleted();
          return;
        }
        TicketCategoryView cat = catOpt.get();
        boolean valid = "PUBLISHED".equals(perf.status()) && "ACTIVE".equals(cat.status());
        responseObserver.onNext(
            ValidateReferencesResponse.newBuilder()
                .setValid(valid)
                .setPerformanceStatus(perf.status())
                .setConfiguredCapacity(cat.configuredCapacity())
                .setPerformanceVersion(perf.version())
                .setRejectionReason(valid ? "" : "INACTIVE_OR_UNPUBLISHED")
                .build());
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void getPerformancePolicy(
        GetPerformancePolicyRequest request,
        StreamObserver<GetPerformancePolicyResponse> responseObserver) {
      try {
        UUID perfId = UUID.fromString(request.getPerformanceId());
        Optional<PerformanceView> view = performanceReadPort.findViewById(perfId);
        if (view.isEmpty()) {
          responseObserver.onError(
              Status.NOT_FOUND
                  .withDescription("Performance not found: " + perfId)
                  .asRuntimeException());
          return;
        }
        responseObserver.onNext(toProtoPolicy(view.get()));
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void exportCatalogSnapshot(
        ExportCatalogSnapshotRequest request,
        StreamObserver<ExportCatalogSnapshotResponse> responseObserver) {
      int pageSize = request.getPageSize() > 0 ? Math.min(request.getPageSize(), 500) : 100;
      String cursor = request.getCursor() == null ? "" : request.getCursor().trim();
      List<PerformanceView> filtered =
          performanceReadPort.listAllViews().stream()
              .sorted(Comparator.comparing(p -> p.performanceId().toString()))
              .filter(p -> cursor.isBlank() || p.performanceId().toString().compareTo(cursor) > 0)
              .toList();
      int count = Math.min(pageSize, filtered.size());
      List<PerformanceView> page = filtered.subList(0, count);
      ExportCatalogSnapshotResponse.Builder resp = ExportCatalogSnapshotResponse.newBuilder();
      long watermark = 0L;
      for (PerformanceView p : page) {
        watermark = Math.max(watermark, p.version());
        resp.addPerformances(toProtoPolicy(p));
      }
      if (filtered.size() > count && !page.isEmpty()) {
        resp.setNextCursor(page.getLast().performanceId().toString());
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
