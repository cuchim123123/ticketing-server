package ticketing.ticketing.modules.ticket.infrastructure.grpc;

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
import ticketing.contracts.ticketing.v1.ExportEntitlementsSnapshotRequest;
import ticketing.contracts.ticketing.v1.ExportEntitlementsSnapshotResponse;
import ticketing.contracts.ticketing.v1.GetBookingEntitlementStatusRequest;
import ticketing.contracts.ticketing.v1.GetBookingEntitlementStatusResponse;
import ticketing.contracts.ticketing.v1.TicketingInternalServiceGrpc;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketReadPort;

/**
 * Production typed Netty HTTP/2 gRPC server generated from {@code
 * contracts/grpc/proto/ticketing/v1/ticketing_internal.proto}. Strictly credential-free: raw signed
 * QR JWS credentials are NEVER exposed over internal gRPC.
 */
public final class TicketingGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(TicketingGrpcServer.class);
  public static final Metadata.Key<String> INTERNAL_TOKEN_HEADER =
      Metadata.Key.of("x-internal-service-token", Metadata.ASCII_STRING_MARSHALLER);

  private final String bindAddress;
  private final int port;
  private final String internalAuthToken;
  private final TicketReadPort ticketReadPort;
  private Server server;

  public TicketingGrpcServer(
      String bindAddress, int port, String internalAuthToken, TicketReadPort ticketReadPort) {
    this.bindAddress =
        bindAddress != null && !bindAddress.isBlank() ? bindAddress.trim() : "127.0.0.1";
    this.port = port;
    this.internalAuthToken = internalAuthToken == null ? "" : internalAuthToken.trim();
    this.ticketReadPort = Objects.requireNonNull(ticketReadPort, "ticketReadPort required");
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
    LOGGER.info("TicketingGrpcServer listening on {}:{}", bindAddress, server.getPort());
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

  private static GetBookingEntitlementStatusResponse toProtoEntitlement(
      TicketReadPort.BookingEntitlementStatusView v) {
    return GetBookingEntitlementStatusResponse.newBuilder()
        .setBookingId(v.bookingId().toString())
        .setPerformanceId(v.performanceId().toString())
        .setCustomerId(v.customerId().toString())
        .setEntitlementStatus(v.entitlementStatus())
        .setAvailabilityStatus(v.availabilityStatus())
        .setAvailableVerifiedAt(
            v.availableVerifiedAt() == null ? "" : v.availableVerifiedAt().toString())
        .setBlockedAt(v.blockedAt() == null ? "" : v.blockedAt().toString())
        .setTicketCount(v.ticketCount())
        .setVersion(v.version())
        .build();
  }

  private final class ServiceImpl
      extends TicketingInternalServiceGrpc.TicketingInternalServiceImplBase {
    @Override
    public void getBookingEntitlementStatus(
        GetBookingEntitlementStatusRequest request,
        StreamObserver<GetBookingEntitlementStatusResponse> responseObserver) {
      try {
        UUID bookingId = UUID.fromString(request.getBookingId());
        Optional<TicketReadPort.BookingEntitlementStatusView> opt =
            ticketReadPort.findEntitlementStatusByBookingId(bookingId);
        if (opt.isEmpty()) {
          responseObserver.onError(
              Status.NOT_FOUND
                  .withDescription("Entitlement not found for booking: " + bookingId)
                  .asRuntimeException());
          return;
        }
        responseObserver.onNext(toProtoEntitlement(opt.get()));
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void exportEntitlementsSnapshot(
        ExportEntitlementsSnapshotRequest request,
        StreamObserver<ExportEntitlementsSnapshotResponse> responseObserver) {
      int pageSize = request.getPageSize() > 0 ? Math.min(request.getPageSize(), 500) : 100;
      String cursor = request.getCursor() == null ? "" : request.getCursor().trim();
      List<TicketReadPort.BookingEntitlementStatusView> filtered =
          ticketReadPort.listAllEntitlementStatuses().stream()
              .sorted(Comparator.comparing(e -> e.bookingId().toString()))
              .filter(e -> cursor.isBlank() || e.bookingId().toString().compareTo(cursor) > 0)
              .toList();
      int count = Math.min(pageSize, filtered.size());
      List<TicketReadPort.BookingEntitlementStatusView> page = filtered.subList(0, count);
      ExportEntitlementsSnapshotResponse.Builder resp =
          ExportEntitlementsSnapshotResponse.newBuilder();
      long watermark = 0L;
      for (TicketReadPort.BookingEntitlementStatusView e : page) {
        watermark = Math.max(watermark, e.version());
        resp.addEntitlements(toProtoEntitlement(e));
      }
      if (filtered.size() > count && !page.isEmpty()) {
        resp.setNextCursor(page.getLast().bookingId().toString());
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
