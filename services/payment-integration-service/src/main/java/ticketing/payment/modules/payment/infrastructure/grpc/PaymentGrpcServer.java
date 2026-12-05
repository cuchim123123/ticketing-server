package ticketing.payment.modules.payment.infrastructure.grpc;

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
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.contracts.payment.v1.GetPaymentSessionEvidenceRequest;
import ticketing.contracts.payment.v1.GetPaymentSessionEvidenceResponse;
import ticketing.contracts.payment.v1.GetPerformancePaymentGateRequest;
import ticketing.contracts.payment.v1.GetPerformancePaymentGateResponse;
import ticketing.contracts.payment.v1.PaymentInternalServiceGrpc;
import ticketing.payment.modules.payment.application.models.PaymentProviderView;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentReadPort;

/**
 * Production typed Netty HTTP/2 gRPC server generated from {@code
 * contracts/grpc/proto/payment/v1/payment_internal.proto}.
 */
public final class PaymentGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(PaymentGrpcServer.class);
  public static final Metadata.Key<String> INTERNAL_TOKEN_HEADER =
      Metadata.Key.of("x-internal-service-token", Metadata.ASCII_STRING_MARSHALLER);

  private final String bindAddress;
  private final int port;
  private final String internalAuthToken;
  private final PaymentReadPort paymentReadPort;
  private Server server;

  public PaymentGrpcServer(
      String bindAddress, int port, String internalAuthToken, PaymentReadPort paymentReadPort) {
    this.bindAddress =
        bindAddress != null && !bindAddress.isBlank() ? bindAddress.trim() : "127.0.0.1";
    this.port = port;
    this.internalAuthToken = internalAuthToken == null ? "" : internalAuthToken.trim();
    this.paymentReadPort = Objects.requireNonNull(paymentReadPort, "paymentReadPort required");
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
    LOGGER.info("PaymentGrpcServer listening on {}:{}", bindAddress, server.getPort());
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

  private final class ServiceImpl
      extends PaymentInternalServiceGrpc.PaymentInternalServiceImplBase {
    @Override
    public void getPaymentSessionEvidence(
        GetPaymentSessionEvidenceRequest request,
        StreamObserver<GetPaymentSessionEvidenceResponse> responseObserver) {
      try {
        UUID bookingId = UUID.fromString(request.getBookingId());
        Optional<PaymentProviderView.SessionView> opt =
            paymentReadPort.findSessionByBookingId(bookingId);
        if (opt.isEmpty()) {
          responseObserver.onNext(
              GetPaymentSessionEvidenceResponse.newBuilder()
                  .setSessionExists(false)
                  .setBookingId(bookingId.toString())
                  .setSafeForUnpaidRelease(false)
                  .build());
          responseObserver.onCompleted();
          return;
        }
        PaymentProviderView.SessionView s = opt.get();
        responseObserver.onNext(
            GetPaymentSessionEvidenceResponse.newBuilder()
                .setSessionExists(true)
                .setPaymentSessionId(s.paymentSessionId().toString())
                .setBookingId(s.bookingId().toString())
                .setInitiationGateStatus(s.initiationGateStatus())
                .setCollectionStatus(s.collectionStatus())
                .setActiveProviderCode(s.activeProviderCode() == null ? "" : s.activeProviderCode())
                .setCollectedProviderCode(
                    s.collectedProviderCode() == null ? "" : s.collectedProviderCode())
                .setSafeForUnpaidRelease(s.safeForUnpaidRelease())
                .setVersion(s.version())
                .build());
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void getPerformancePaymentGate(
        GetPerformancePaymentGateRequest request,
        StreamObserver<GetPerformancePaymentGateResponse> responseObserver) {
      try {
        UUID performanceId = UUID.fromString(request.getPerformanceId());
        Optional<PaymentReadPort.PerformancePaymentGateView> opt =
            paymentReadPort.findPerformancePaymentGate(performanceId);
        if (opt.isEmpty()) {
          responseObserver.onNext(
              GetPerformancePaymentGateResponse.newBuilder()
                  .setPerformanceId(performanceId.toString())
                  .setGateStatus("OPEN")
                  .setUpdatedAt("")
                  .build());
          responseObserver.onCompleted();
          return;
        }
        PaymentReadPort.PerformancePaymentGateView gate = opt.get();
        responseObserver.onNext(
            GetPerformancePaymentGateResponse.newBuilder()
                .setPerformanceId(gate.performanceId().toString())
                .setGateStatus(gate.gateStatus())
                .setUpdatedAt(gate.updatedAt() == null ? "" : gate.updatedAt().toString())
                .build());
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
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
