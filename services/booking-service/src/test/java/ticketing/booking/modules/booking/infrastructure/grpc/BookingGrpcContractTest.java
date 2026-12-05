package ticketing.booking.modules.booking.infrastructure.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
import ticketing.booking.modules.booking.application.models.BookingDetailView;
import ticketing.booking.modules.booking.application.models.BookingSummary;
import ticketing.booking.modules.booking.application.ports.outbound.BookingReadPort;
import ticketing.contracts.booking.v1.BookingInternalServiceGrpc;
import ticketing.contracts.booking.v1.ExportBookingsSnapshotRequest;
import ticketing.contracts.booking.v1.ExportBookingsSnapshotResponse;
import ticketing.contracts.booking.v1.GetBookingCommercialSummaryRequest;
import ticketing.contracts.booking.v1.GetBookingCommercialSummaryResponse;

final class BookingGrpcContractTest {
  @Test
  void servesGeneratedTypedProtobufContractWithAuthAndPagination() throws Exception {
    UUID bookingId = UUID.randomUUID();
    UUID resId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    UUID campaignId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    Instant deadline = Instant.parse("2027-01-10T10:15:00Z");

    BookingReadPort.BookingCommercialSummaryView summary =
        new BookingReadPort.BookingCommercialSummaryView(
            bookingId,
            resId,
            customerId,
            campaignId,
            perfId,
            "PAID",
            "ISSUED",
            30000L,
            "USD",
            deadline,
            4L);

    BookingReadPort readPort =
        new BookingReadPort() {
          @Override
          public Optional<BookingDetailView> findDetailById(UUID id) {
            return Optional.empty();
          }

          @Override
          public List<BookingSummary> listByCustomer(UUID cid) {
            return List.of();
          }

          @Override
          public Optional<BookingCommercialSummaryView> findCommercialSummaryById(UUID id) {
            return bookingId.equals(id) ? Optional.of(summary) : Optional.empty();
          }

          @Override
          public List<BookingCommercialSummaryView> listAllCommercialSummaries() {
            return List.of(summary);
          }
        };

    BookingGrpcServer server = new BookingGrpcServer("127.0.0.1", 0, "booking-secret", readPort);
    server.start();
    ManagedChannel channel =
        NettyChannelBuilder.forAddress("127.0.0.1", server.listeningPort()).usePlaintext().build();
    try {
      BookingInternalServiceGrpc.BookingInternalServiceBlockingStub unauth =
          BookingInternalServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(2, TimeUnit.SECONDS);
      StatusRuntimeException ex =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  unauth.getBookingCommercialSummary(
                      GetBookingCommercialSummaryRequest.newBuilder()
                          .setBookingId(bookingId.toString())
                          .build()));
      assertEquals(Status.Code.UNAUTHENTICATED, ex.getStatus().getCode());

      Metadata headers = new Metadata();
      headers.put(BookingGrpcServer.INTERNAL_TOKEN_HEADER, "booking-secret");
      BookingInternalServiceGrpc.BookingInternalServiceBlockingStub stub =
          BookingInternalServiceGrpc.newBlockingStub(channel)
              .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
              .withDeadlineAfter(2, TimeUnit.SECONDS);

      GetBookingCommercialSummaryResponse resp =
          stub.getBookingCommercialSummary(
              GetBookingCommercialSummaryRequest.newBuilder()
                  .setBookingId(bookingId.toString())
                  .build());
      assertEquals("PAID", resp.getStatus());
      assertEquals("ISSUED", resp.getFulfillmentStatus());
      assertEquals(30000L, resp.getTotalAmount());
      assertEquals(4L, resp.getVersion());

      ExportBookingsSnapshotResponse export =
          stub.exportBookingsSnapshot(
              ExportBookingsSnapshotRequest.newBuilder().setPageSize(10).build());
      assertEquals(1, export.getBookingsCount());
      assertEquals(4L, export.getSnapshotWatermark());
    } finally {
      channel.shutdownNow();
      server.stop();
    }
  }
}
