package ticketing.inventoryreservation.modules.inventory.infrastructure.grpc;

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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingResult;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryQuery;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryResult;
import ticketing.inventoryreservation.modules.inventory.application.queries.getreservationoperation.GetReservationOperationHandler;
import ticketing.inventoryreservation.modules.inventory.application.queries.getreservationoperation.GetReservationOperationQuery;
import ticketing.inventoryreservation.modules.inventory.application.queries.getreservationoperation.GetReservationOperationResult;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Production Netty HTTP/2 gRPC server implementing {@code
 * ticketing.inventory.v1.InventoryInternalService} ({@code
 * contracts/grpc/proto/inventory/v1/inventory_internal.proto}).
 */
public final class InventoryGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(InventoryGrpcServer.class);

  public static final String SERVICE_NAME = "ticketing.inventory.v1.InventoryInternalService";

  public static final MethodDescriptor<Struct, Struct> GET_RESERVATION_STATUS =
      unaryMethod(SERVICE_NAME, "GetReservationStatus");
  public static final MethodDescriptor<Struct, Struct> GET_PERFORMANCE_INVENTORY =
      unaryMethod(SERVICE_NAME, "GetPerformanceInventorySnapshot");
  public static final MethodDescriptor<Struct, Struct> ENUMERATE_PERFORMANCE_RESERVATIONS =
      unaryMethod(SERVICE_NAME, "EnumeratePerformanceReservations");
  public static final MethodDescriptor<Struct, Struct> EXPORT_INVENTORY_SNAPSHOT =
      unaryMethod(SERVICE_NAME, "ExportInventorySnapshot");
  public static final MethodDescriptor<Struct, Struct> MANAGE_GRANT_BINDING =
      unaryMethod(SERVICE_NAME, "ManageGrantBinding");

  private final int port;
  private final ManageGrantBindingHandler manageGrantBindingHandler;
  private final GetPerformanceInventoryHandler performanceInventoryHandler;
  private final GetReservationOperationHandler reservationOperationHandler;
  private final InventoryJournalStorePort journalStore;
  private final ObjectMapper objectMapper;
  private Server server;

  public InventoryGrpcServer(
      int port,
      ManageGrantBindingHandler manageGrantBindingHandler,
      GetPerformanceInventoryHandler performanceInventoryHandler,
      GetReservationOperationHandler reservationOperationHandler,
      InventoryJournalStorePort journalStore,
      ObjectMapper objectMapper) {
    this.port = port;
    this.manageGrantBindingHandler =
        Objects.requireNonNull(manageGrantBindingHandler, "manageGrantBindingHandler required");
    this.performanceInventoryHandler =
        Objects.requireNonNull(performanceInventoryHandler, "performanceInventoryHandler required");
    this.reservationOperationHandler =
        Objects.requireNonNull(reservationOperationHandler, "reservationOperationHandler required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required");
  }

  @PostConstruct
  public void start() throws IOException {
    ServerServiceDefinition serviceDef =
        ServerServiceDefinition.builder(SERVICE_NAME)
            .addMethod(
                GET_RESERVATION_STATUS, ServerCalls.asyncUnaryCall(this::handleReservationStatus))
            .addMethod(
                GET_PERFORMANCE_INVENTORY,
                ServerCalls.asyncUnaryCall(this::handlePerformanceInventory))
            .addMethod(
                ENUMERATE_PERFORMANCE_RESERVATIONS,
                ServerCalls.asyncUnaryCall(this::handleEnumerateReservations))
            .addMethod(
                EXPORT_INVENTORY_SNAPSHOT,
                ServerCalls.asyncUnaryCall(this::handlePerformanceInventory))
            .addMethod(
                MANAGE_GRANT_BINDING, ServerCalls.asyncUnaryCall(this::handleManageGrantBinding))
            .build();
    this.server =
        NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port))
            .addService(serviceDef)
            .build()
            .start();
    LOGGER.info("InventoryGrpcServer listening on 127.0.0.1:{}", server.getPort());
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

  private void handleReservationStatus(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      String operationId = node.path("operationId").asText("");
      GetReservationOperationResult res =
          reservationOperationHandler.execute(new GetReservationOperationQuery(operationId));
      responseObserver.onNext(toStruct(res));
      responseObserver.onCompleted();
    } catch (InventoryDomainException ex) {
      responseObserver.onError(
          Status.FAILED_PRECONDITION.withDescription(ex.getMessage()).asRuntimeException());
    } catch (IOException ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  private void handlePerformanceInventory(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID performanceId = UUID.fromString(node.path("performanceId").asText());
      GetPerformanceInventoryResult res =
          performanceInventoryHandler.execute(new GetPerformanceInventoryQuery(performanceId));
      responseObserver.onNext(toStruct(res));
      responseObserver.onCompleted();
    } catch (IllegalArgumentException ex) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
    } catch (IOException ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  private void handleEnumerateReservations(
      Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID performanceId = UUID.fromString(node.path("performanceId").asText());
      List<ReservationSnapshot> list = journalStore.enumeratePerformanceReservations(performanceId);
      Map<String, Object> out = new LinkedHashMap<>();
      out.put("performanceId", performanceId.toString());
      out.put("count", list.size());
      out.put("reservations", list);
      responseObserver.onNext(toStruct(out));
      responseObserver.onCompleted();
    } catch (IllegalArgumentException ex) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
    } catch (IOException ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  private void handleManageGrantBinding(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      ManageGrantBindingResult res =
          manageGrantBindingHandler.execute(
              new ManageGrantBindingCommand(
                  node.path("operationId").asText(),
                  UUID.fromString(node.path("performanceId").asText()),
                  node.path("laneId").asInt(),
                  node.path("revoke").asBoolean(false),
                  node.path("bindingKey").asText()));
      responseObserver.onNext(toStruct(res));
      responseObserver.onCompleted();
    } catch (InventoryDomainException ex) {
      responseObserver.onError(
          Status.FAILED_PRECONDITION
              .withDescription(ex.code().name() + ":" + ex.getMessage())
              .asRuntimeException());
    } catch (IllegalArgumentException ex) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
    } catch (IOException ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  private JsonNode toJsonNode(Struct struct) throws IOException {
    String json = JsonFormat.printer().omittingInsignificantWhitespace().print(struct);
    return objectMapper.readTree(json);
  }

  private Struct toStruct(Object obj) throws IOException {
    try {
      String json = objectMapper.writeValueAsString(obj);
      Struct.Builder builder = Struct.newBuilder();
      JsonFormat.parser().ignoringUnknownFields().merge(json, builder);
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
