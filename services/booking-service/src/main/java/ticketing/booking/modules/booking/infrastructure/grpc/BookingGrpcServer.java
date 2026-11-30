package ticketing.booking.modules.booking.infrastructure.grpc;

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
import ticketing.booking.modules.booking.application.exceptions.BookingNotFoundException;
import ticketing.booking.modules.booking.application.queries.getbookingdetail.GetBookingDetailHandler;
import ticketing.booking.modules.booking.application.queries.getbookingdetail.GetBookingDetailQuery;
import ticketing.booking.modules.booking.application.queries.listcustomerbookings.ListCustomerBookingsHandler;
import ticketing.booking.modules.booking.application.queries.listcustomerbookings.ListCustomerBookingsQuery;

/**
 * Production Netty HTTP/2 gRPC server implementing {@code
 * ticketing.booking.v1.BookingInternalService}.
 */
public final class BookingGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(BookingGrpcServer.class);
  public static final String SERVICE_NAME = "ticketing.booking.v1.BookingInternalService";

  public static final MethodDescriptor<Struct, Struct> GET_BOOKING =
      unaryMethod(SERVICE_NAME, "GetBooking");
  public static final MethodDescriptor<Struct, Struct> LIST_CUSTOMER_BOOKINGS =
      unaryMethod(SERVICE_NAME, "ListCustomerBookings");

  private final int port;
  private final GetBookingDetailHandler getBookingDetailHandler;
  private final ListCustomerBookingsHandler listCustomerBookingsHandler;
  private final ObjectMapper objectMapper;
  private Server server;

  public BookingGrpcServer(
      int port,
      GetBookingDetailHandler getBookingDetailHandler,
      ListCustomerBookingsHandler listCustomerBookingsHandler,
      ObjectMapper objectMapper) {
    this.port = port;
    this.getBookingDetailHandler =
        Objects.requireNonNull(getBookingDetailHandler, "getBookingDetailHandler required");
    this.listCustomerBookingsHandler =
        Objects.requireNonNull(listCustomerBookingsHandler, "listCustomerBookingsHandler required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  @PostConstruct
  public void start() throws IOException {
    ServerServiceDefinition def =
        ServerServiceDefinition.builder(SERVICE_NAME)
            .addMethod(GET_BOOKING, ServerCalls.asyncUnaryCall(this::handleGetBooking))
            .addMethod(
                LIST_CUSTOMER_BOOKINGS,
                ServerCalls.asyncUnaryCall(this::handleListCustomerBookings))
            .build();
    this.server =
        NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port))
            .addService(def)
            .build()
            .start();
    LOGGER.info("BookingGrpcServer listening on 127.0.0.1:{}", server.getPort());
  }

  @PreDestroy
  public void stop() {
    if (server != null) {
      server.shutdown();
    }
  }

  private void handleGetBooking(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID bookingId = UUID.fromString(node.path("bookingId").asText());
      responseObserver.onNext(
          toStruct(
              getBookingDetailHandler.handle(
                  new GetBookingDetailQuery(bookingId, bookingId, true))));
      responseObserver.onCompleted();
    } catch (BookingNotFoundException ex) {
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

  private void handleListCustomerBookings(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID customerId = UUID.fromString(node.path("customerId").asText());
      responseObserver.onNext(
          toStruct(listCustomerBookingsHandler.handle(new ListCustomerBookingsQuery(customerId))));
      responseObserver.onCompleted();
    } catch (IllegalArgumentException ex) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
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
