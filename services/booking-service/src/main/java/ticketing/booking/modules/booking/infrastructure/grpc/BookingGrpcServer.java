package ticketing.booking.modules.booking.infrastructure.grpc;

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
import ticketing.booking.modules.booking.application.ports.outbound.BookingReadPort;
import ticketing.contracts.booking.v1.BookingInternalServiceGrpc;
import ticketing.contracts.booking.v1.ExportBookingsSnapshotRequest;
import ticketing.contracts.booking.v1.ExportBookingsSnapshotResponse;
import ticketing.contracts.booking.v1.GetBookingCommercialSummaryRequest;
import ticketing.contracts.booking.v1.GetBookingCommercialSummaryResponse;

/**
 * Production typed Netty HTTP/2 gRPC server generated from {@code
 * contracts/grpc/proto/booking/v1/booking_internal.proto}.
 */
public final class BookingGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(BookingGrpcServer.class);
  public static final Metadata.Key<String> INTERNAL_TOKEN_HEADER =
      Metadata.Key.of("x-internal-service-token", Metadata.ASCII_STRING_MARSHALLER);

  private final String bindAddress;
  private final int port;
  private final String internalAuthToken;
  private final BookingReadPort bookingReadPort;
  private Server server;

  public BookingGrpcServer(
      String bindAddress, int port, String internalAuthToken, BookingReadPort bookingReadPort) {
    this.bindAddress =
        bindAddress != null && !bindAddress.isBlank() ? bindAddress.trim() : "127.0.0.1";
    this.port = port;
    this.internalAuthToken = internalAuthToken == null ? "" : internalAuthToken.trim();
    this.bookingReadPort = Objects.requireNonNull(bookingReadPort, "bookingReadPort required");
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
    LOGGER.info("BookingGrpcServer listening on {}:{}", bindAddress, server.getPort());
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

  private static GetBookingCommercialSummaryResponse toProtoBooking(
      BookingReadPort.BookingCommercialSummaryView b) {
    return GetBookingCommercialSummaryResponse.newBuilder()
        .setBookingId(b.bookingId().toString())
        .setReservationId(b.reservationId().toString())
        .setCustomerId(b.customerId().toString())
        .setCampaignId(b.campaignId().toString())
        .setPerformanceId(b.performanceId().toString())
        .setStatus(b.status())
        .setFulfillmentStatus(b.fulfillmentStatus())
        .setTotalAmount(b.totalAmount())
        .setCurrency(b.currency())
        .setCheckoutDeadline(b.checkoutDeadline() == null ? "" : b.checkoutDeadline().toString())
        .setVersion(b.version())
        .build();
  }

  private final class ServiceImpl
      extends BookingInternalServiceGrpc.BookingInternalServiceImplBase {
    @Override
    public void getBookingCommercialSummary(
        GetBookingCommercialSummaryRequest request,
        StreamObserver<GetBookingCommercialSummaryResponse> responseObserver) {
      try {
        UUID bookingId = UUID.fromString(request.getBookingId());
        Optional<BookingReadPort.BookingCommercialSummaryView> view =
            bookingReadPort.findCommercialSummaryById(bookingId);
        if (view.isEmpty()) {
          responseObserver.onError(
              Status.NOT_FOUND
                  .withDescription("Booking not found: " + bookingId)
                  .asRuntimeException());
          return;
        }
        responseObserver.onNext(toProtoBooking(view.get()));
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void exportBookingsSnapshot(
        ExportBookingsSnapshotRequest request,
        StreamObserver<ExportBookingsSnapshotResponse> responseObserver) {
      int pageSize = request.getPageSize() > 0 ? Math.min(request.getPageSize(), 500) : 100;
      String cursor = request.getCursor() == null ? "" : request.getCursor().trim();
      List<BookingReadPort.BookingCommercialSummaryView> filtered =
          bookingReadPort.listAllCommercialSummaries().stream()
              .sorted(Comparator.comparing(b -> b.bookingId().toString()))
              .filter(b -> cursor.isBlank() || b.bookingId().toString().compareTo(cursor) > 0)
              .toList();
      int count = Math.min(pageSize, filtered.size());
      List<BookingReadPort.BookingCommercialSummaryView> page = filtered.subList(0, count);
      ExportBookingsSnapshotResponse.Builder resp = ExportBookingsSnapshotResponse.newBuilder();
      long watermark = 0L;
      for (BookingReadPort.BookingCommercialSummaryView b : page) {
        watermark = Math.max(watermark, b.version());
        resp.addBookings(toProtoBooking(b));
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
