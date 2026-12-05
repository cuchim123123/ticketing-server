package ticketing.payment.modules.payment.infrastructure.grpc;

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
import ticketing.contracts.payment.v1.GetPaymentSessionEvidenceRequest;
import ticketing.contracts.payment.v1.GetPaymentSessionEvidenceResponse;
import ticketing.contracts.payment.v1.GetPerformancePaymentGateRequest;
import ticketing.contracts.payment.v1.GetPerformancePaymentGateResponse;
import ticketing.contracts.payment.v1.PaymentInternalServiceGrpc;
import ticketing.payment.modules.payment.application.models.PaymentProviderView;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentReadPort;

final class PaymentGrpcContractTest {
  @Test
  void servesGeneratedTypedProtobufContractWithAuth() throws Exception {
    UUID sessionId = UUID.randomUUID();
    UUID bookingId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID custId = UUID.randomUUID();
    Instant now = Instant.parse("2027-01-10T10:00:00Z");

    PaymentProviderView.SessionView session =
        new PaymentProviderView.SessionView(
            sessionId,
            bookingId,
            perfId,
            custId,
            25000L,
            "USD",
            "CLOSED",
            "NOT_COLLECTED",
            "STRIPE",
            null,
            true,
            3L,
            now,
            now,
            List.of());
    PaymentReadPort.PerformancePaymentGateView gate =
        new PaymentReadPort.PerformancePaymentGateView(perfId, "CLOSED", now);

    PaymentReadPort readPort =
        new PaymentReadPort() {
          @Override
          public Optional<PaymentProviderView.SessionView> findSessionByBookingId(UUID bid) {
            return bookingId.equals(bid) ? Optional.of(session) : Optional.empty();
          }

          @Override
          public List<PaymentProviderView.QuarantineView> listQuarantined() {
            return List.of();
          }

          @Override
          public Optional<PerformancePaymentGateView> findPerformancePaymentGate(UUID pid) {
            return perfId.equals(pid) ? Optional.of(gate) : Optional.empty();
          }
        };

    PaymentGrpcServer server = new PaymentGrpcServer("127.0.0.1", 0, "pay-secret", readPort);
    server.start();
    ManagedChannel channel =
        NettyChannelBuilder.forAddress("127.0.0.1", server.listeningPort()).usePlaintext().build();
    try {
      PaymentInternalServiceGrpc.PaymentInternalServiceBlockingStub unauth =
          PaymentInternalServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(2, TimeUnit.SECONDS);
      StatusRuntimeException ex =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  unauth.getPaymentSessionEvidence(
                      GetPaymentSessionEvidenceRequest.newBuilder()
                          .setBookingId(bookingId.toString())
                          .build()));
      assertEquals(Status.Code.UNAUTHENTICATED, ex.getStatus().getCode());

      Metadata headers = new Metadata();
      headers.put(PaymentGrpcServer.INTERNAL_TOKEN_HEADER, "pay-secret");
      PaymentInternalServiceGrpc.PaymentInternalServiceBlockingStub stub =
          PaymentInternalServiceGrpc.newBlockingStub(channel)
              .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
              .withDeadlineAfter(2, TimeUnit.SECONDS);

      GetPaymentSessionEvidenceResponse ev =
          stub.getPaymentSessionEvidence(
              GetPaymentSessionEvidenceRequest.newBuilder()
                  .setBookingId(bookingId.toString())
                  .build());
      assertTrue(ev.getSessionExists());
      assertTrue(ev.getSafeForUnpaidRelease());
      assertEquals("CLOSED", ev.getInitiationGateStatus());
      assertEquals(3L, ev.getVersion());

      GetPaymentSessionEvidenceResponse missing =
          stub.getPaymentSessionEvidence(
              GetPaymentSessionEvidenceRequest.newBuilder()
                  .setBookingId(UUID.randomUUID().toString())
                  .build());
      assertFalse(missing.getSessionExists());

      GetPerformancePaymentGateResponse gateResp =
          stub.getPerformancePaymentGate(
              GetPerformancePaymentGateRequest.newBuilder()
                  .setPerformanceId(perfId.toString())
                  .build());
      assertEquals("CLOSED", gateResp.getGateStatus());
    } finally {
      channel.shutdownNow();
      server.stop();
    }
  }
}
