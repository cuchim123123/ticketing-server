package ticketing.ticketing.modules.ticket.infrastructure.grpc;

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
import ticketing.ticketing.modules.ticket.application.exceptions.TicketNotFoundException;
import ticketing.ticketing.modules.ticket.application.queries.getticketcredential.GetTicketCredentialHandler;
import ticketing.ticketing.modules.ticket.application.queries.getticketcredential.GetTicketCredentialQuery;
import ticketing.ticketing.modules.ticket.application.queries.listcustomertickets.ListCustomerTicketsHandler;
import ticketing.ticketing.modules.ticket.application.queries.listcustomertickets.ListCustomerTicketsQuery;

/**
 * Production Netty HTTP/2 gRPC server implementing {@code
 * ticketing.ticketing.v1.TicketingInternalService}.
 */
public final class TicketingGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(TicketingGrpcServer.class);
  public static final String SERVICE_NAME = "ticketing.ticketing.v1.TicketingInternalService";

  public static final MethodDescriptor<Struct, Struct> GET_TICKET_CREDENTIAL =
      unaryMethod(SERVICE_NAME, "GetTicketCredential");
  public static final MethodDescriptor<Struct, Struct> LIST_CUSTOMER_TICKETS =
      unaryMethod(SERVICE_NAME, "ListCustomerTickets");

  private final int port;
  private final GetTicketCredentialHandler getCredentialHandler;
  private final ListCustomerTicketsHandler listCustomerTicketsHandler;
  private final ObjectMapper objectMapper;
  private Server server;

  public TicketingGrpcServer(
      int port,
      GetTicketCredentialHandler getCredentialHandler,
      ListCustomerTicketsHandler listCustomerTicketsHandler,
      ObjectMapper objectMapper) {
    this.port = port;
    this.getCredentialHandler =
        Objects.requireNonNull(getCredentialHandler, "getCredentialHandler required");
    this.listCustomerTicketsHandler =
        Objects.requireNonNull(listCustomerTicketsHandler, "listCustomerTicketsHandler required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  @PostConstruct
  public void start() throws IOException {
    ServerServiceDefinition def =
        ServerServiceDefinition.builder(SERVICE_NAME)
            .addMethod(GET_TICKET_CREDENTIAL, ServerCalls.asyncUnaryCall(this::handleGetCredential))
            .addMethod(
                LIST_CUSTOMER_TICKETS, ServerCalls.asyncUnaryCall(this::handleListCustomerTickets))
            .build();
    this.server =
        NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port))
            .addService(def)
            .build()
            .start();
    LOGGER.info("TicketingGrpcServer listening on 127.0.0.1:{}", server.getPort());
  }

  @PreDestroy
  public void stop() {
    if (server != null) {
      server.shutdown();
    }
  }

  private void handleGetCredential(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID ticketId = UUID.fromString(node.path("ticketId").asText());
      UUID requesterId = UUID.fromString(node.path("requesterId").asText());
      responseObserver.onNext(
          toStruct(
              getCredentialHandler.handle(new GetTicketCredentialQuery(ticketId, requesterId))));
      responseObserver.onCompleted();
    } catch (TicketNotFoundException ex) {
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

  private void handleListCustomerTickets(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID customerId = UUID.fromString(node.path("customerId").asText());
      responseObserver.onNext(
          toStruct(listCustomerTicketsHandler.handle(new ListCustomerTicketsQuery(customerId))));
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
