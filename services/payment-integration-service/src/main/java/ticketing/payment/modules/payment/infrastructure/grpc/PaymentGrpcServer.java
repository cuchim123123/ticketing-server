package ticketing.payment.modules.payment.infrastructure.grpc;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import com.google.protobuf.util.JsonFormat;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.payment.modules.payment.application.exceptions.PaymentSessionNotFoundException;
import ticketing.payment.modules.payment.application.queries.getpaymentsessionbybooking.GetPaymentSessionByBookingHandler;
import ticketing.payment.modules.payment.application.queries.getpaymentsessionbybooking.GetPaymentSessionByBookingQuery;
import ticketing.payment.modules.payment.application.queries.listpaymentproviders.ListPaymentProvidersHandler;
import ticketing.payment.modules.payment.application.queries.listpaymentproviders.ListPaymentProvidersQuery;

/**
 * Production Netty HTTP/2 gRPC server implementing {@code
 * ticketing.payment.v1.PaymentInternalService}.
 */
public final class PaymentGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(PaymentGrpcServer.class);
  public static final String SERVICE_NAME = "ticketing.payment.v1.PaymentInternalService";

  public static final MethodDescriptor<Struct, Struct> GET_SESSION_BY_BOOKING =
      unaryMethod(SERVICE_NAME, "GetPaymentSessionByBooking");
  public static final MethodDescriptor<Struct, Struct> LIST_PROVIDERS =
      unaryMethod(SERVICE_NAME, "ListPaymentProviders");

  private final int port;
  private final GetPaymentSessionByBookingHandler getSessionHandler;
  private final ListPaymentProvidersHandler listProvidersHandler;
  private final ObjectMapper objectMapper;
  private Server server;

  public PaymentGrpcServer(
      int port,
      GetPaymentSessionByBookingHandler getSessionHandler,
      ListPaymentProvidersHandler listProvidersHandler,
      ObjectMapper objectMapper) {
    this.port = port;
    this.getSessionHandler =
        Objects.requireNonNull(getSessionHandler, "getSessionHandler required");
    this.listProvidersHandler =
        Objects.requireNonNull(listProvidersHandler, "listProvidersHandler required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  @PostConstruct
  public void start() throws IOException {
    ServerServiceDefinition def =
        ServerServiceDefinition.builder(SERVICE_NAME)
            .addMethod(GET_SESSION_BY_BOOKING, ServerCalls.asyncUnaryCall(this::handleGetSession))
            .addMethod(LIST_PROVIDERS, ServerCalls.asyncUnaryCall(this::handleListProviders))
            .build();
    this.server =
        NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port))
            .addService(def)
            .build()
            .start();
    LOGGER.info("PaymentGrpcServer listening on 127.0.0.1:{}", server.getPort());
  }

  @PreDestroy
  public void stop() {
    if (server != null) {
      server.shutdown();
    }
  }

  private void handleGetSession(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID bookingId = UUID.fromString(node.path("bookingId").asText());
      responseObserver.onNext(
          toStruct(getSessionHandler.handle(new GetPaymentSessionByBookingQuery(bookingId))));
      responseObserver.onCompleted();
    } catch (PaymentSessionNotFoundException ex) {
      responseObserver.onError(
          Status.NOT_FOUND.withDescription(ex.getMessage()).asRuntimeException());
    } catch (IllegalArgumentException ex) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
    } catch (IOException ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  private void handleListProviders(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      responseObserver.onNext(
          toStruct(listProvidersHandler.handle(new ListPaymentProvidersQuery())));
      responseObserver.onCompleted();
    } catch (IOException ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  private JsonNode toJsonNode(Struct struct) throws IOException {
    return objectMapper.readTree(
        JsonFormat.printer().omittingInsignificantWhitespace().print(struct));
  }

  private Struct toStruct(Object obj) throws IOException {
    try {
      Struct.Builder builder = Struct.newBuilder();
      JsonFormat.parser()
          .ignoringUnknownFields()
          .merge(objectMapper.writeValueAsString(obj), builder);
      return builder.build();
    } catch (JsonProcessingException ex) {
      return Struct.newBuilder()
          .putFields("error", Value.newBuilder().setStringValue(ex.getMessage()).build())
          .build();
    }
  }

  private static MethodDescriptor<Struct, Struct> unaryMethod(String service, String method) {
    return MethodDescriptor.<Struct, Struct>newBuilder()
        .setType(MethodDescriptor.MethodType.UNARY)
        .setFullMethodName(MethodDescriptor.generateFullMethodName(service, method))
        .setRequestMarshaller(ProtoUtils.marshaller(Struct.getDefaultInstance()))
        .setResponseMarshaller(ProtoUtils.marshaller(Struct.getDefaultInstance()))
        .build();
  }
}
