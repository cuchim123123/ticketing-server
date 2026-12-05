package ticketing.ticketing.modules.ticket.infrastructure.grpc;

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
import ticketing.contracts.ticketing.v1.ExportEntitlementsSnapshotRequest;
import ticketing.contracts.ticketing.v1.ExportEntitlementsSnapshotResponse;
import ticketing.contracts.ticketing.v1.GetBookingEntitlementStatusRequest;
import ticketing.contracts.ticketing.v1.GetBookingEntitlementStatusResponse;
import ticketing.contracts.ticketing.v1.TicketingInternalServiceGrpc;
import ticketing.ticketing.modules.ticket.application.models.TicketCredentialView;
import ticketing.ticketing.modules.ticket.application.models.TicketSummary;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketReadPort;

final class TicketingGrpcContractTest {
  @Test
  void servesCredentialFreeGeneratedTypedProtobufContractWithAuth() throws Exception {
    UUID bookingId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID custId = UUID.randomUUID();
    Instant verifiedAt = Instant.parse("2027-01-10T10:05:00Z");

    TicketReadPort.BookingEntitlementStatusView status =
        new TicketReadPort.BookingEntitlementStatusView(
            bookingId, perfId, custId, "ISSUED", "AVAILABLE", verifiedAt, null, 2, 5L);

    TicketReadPort readPort =
        new TicketReadPort() {
          @Override
          public Optional<TicketCredentialView> findCredentialByTicketId(UUID ticketId) {
            return Optional.empty();
          }

          @Override
          public List<TicketSummary> listByCustomer(UUID customerId) {
            return List.of();
          }

          @Override
          public Optional<BookingEntitlementStatusView> findEntitlementStatusByBookingId(UUID bid) {
            return bookingId.equals(bid) ? Optional.of(status) : Optional.empty();
          }

          @Override
          public List<BookingEntitlementStatusView> listAllEntitlementStatuses() {
            return List.of(status);
          }
        };

    TicketingGrpcServer server = new TicketingGrpcServer("127.0.0.1", 0, "tkt-secret", readPort);
    server.start();
    ManagedChannel channel =
        NettyChannelBuilder.forAddress("127.0.0.1", server.listeningPort()).usePlaintext().build();
    try {
      TicketingInternalServiceGrpc.TicketingInternalServiceBlockingStub unauth =
          TicketingInternalServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(2, TimeUnit.SECONDS);
      StatusRuntimeException ex =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  unauth.getBookingEntitlementStatus(
                      GetBookingEntitlementStatusRequest.newBuilder()
                          .setBookingId(bookingId.toString())
                          .build()));
      assertEquals(Status.Code.UNAUTHENTICATED, ex.getStatus().getCode());

      Metadata headers = new Metadata();
      headers.put(TicketingGrpcServer.INTERNAL_TOKEN_HEADER, "tkt-secret");
      TicketingInternalServiceGrpc.TicketingInternalServiceBlockingStub stub =
          TicketingInternalServiceGrpc.newBlockingStub(channel)
              .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
              .withDeadlineAfter(2, TimeUnit.SECONDS);

      GetBookingEntitlementStatusResponse resp =
          stub.getBookingEntitlementStatus(
              GetBookingEntitlementStatusRequest.newBuilder()
                  .setBookingId(bookingId.toString())
                  .build());
      assertEquals("ISSUED", resp.getEntitlementStatus());
      assertEquals("AVAILABLE", resp.getAvailabilityStatus());
      assertEquals(2, resp.getTicketCount());
      assertEquals(5L, resp.getVersion());
      // Strictly verifies TicketingInternalService exposes ONLY the 2 approved credential-free RPCs
      assertEquals(2, TicketingInternalServiceGrpc.getServiceDescriptor().getMethods().size());

      ExportEntitlementsSnapshotResponse export =
          stub.exportEntitlementsSnapshot(
              ExportEntitlementsSnapshotRequest.newBuilder().setPageSize(10).build());
      assertEquals(1, export.getEntitlementsCount());
      assertEquals(5L, export.getSnapshotWatermark());
    } finally {
      channel.shutdownNow();
      server.stop();
    }
  }
}
