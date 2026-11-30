package ticketing.catalog.modules.performance.infrastructure.grpc;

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
import ticketing.catalog.modules.performance.application.exceptions.PerformanceNotFoundException;
import ticketing.catalog.modules.performance.application.queries.getperformance.GetPerformanceHandler;
import ticketing.catalog.modules.performance.application.queries.getperformance.GetPerformanceQuery;
import ticketing.catalog.modules.performance.application.queries.validatecatalogtarget.ValidateCatalogTargetHandler;
import ticketing.catalog.modules.performance.application.queries.validatecatalogtarget.ValidateCatalogTargetQuery;

/**
 * Production Netty HTTP/2 gRPC server implementing {@code
 * ticketing.catalog.v1.CatalogInternalService} ({@code
 * contracts/grpc/proto/catalog/v1/catalog_internal.proto}).
 */
public final class CatalogGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(CatalogGrpcServer.class);
  public static final String SERVICE_NAME = "ticketing.catalog.v1.CatalogInternalService";

  public static final MethodDescriptor<Struct, Struct> VALIDATE_REFERENCES =
      unaryMethod(SERVICE_NAME, "ValidateEventPerformanceCategory");
  public static final MethodDescriptor<Struct, Struct> GET_PERFORMANCE_POLICY =
      unaryMethod(SERVICE_NAME, "GetPerformancePolicy");
  public static final MethodDescriptor<Struct, Struct> EXPORT_CATALOG_SNAPSHOT =
      unaryMethod(SERVICE_NAME, "ExportCatalogSnapshot");

  private final int port;
  private final ValidateCatalogTargetHandler validateTargetHandler;
  private final GetPerformanceHandler getPerformanceHandler;
  private final ObjectMapper objectMapper;
  private Server server;

  public CatalogGrpcServer(
      int port,
      ValidateCatalogTargetHandler validateTargetHandler,
      GetPerformanceHandler getPerformanceHandler,
      ObjectMapper objectMapper) {
    this.port = port;
    this.validateTargetHandler =
        Objects.requireNonNull(validateTargetHandler, "validateTargetHandler required");
    this.getPerformanceHandler =
        Objects.requireNonNull(getPerformanceHandler, "getPerformanceHandler required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  @PostConstruct
  public void start() throws IOException {
    ServerServiceDefinition def =
        ServerServiceDefinition.builder(SERVICE_NAME)
            .addMethod(VALIDATE_REFERENCES, ServerCalls.asyncUnaryCall(this::handleValidate))
            .addMethod(GET_PERFORMANCE_POLICY, ServerCalls.asyncUnaryCall(this::handlePolicy))
            .addMethod(EXPORT_CATALOG_SNAPSHOT, ServerCalls.asyncUnaryCall(this::handlePolicy))
            .build();
    this.server =
        NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port))
            .addService(def)
            .build()
            .start();
    LOGGER.info("CatalogGrpcServer listening on 127.0.0.1:{}", server.getPort());
  }

  @PreDestroy
  public void stop() {
    if (server != null) {
      server.shutdown();
    }
  }

  private void handleValidate(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID perfId = UUID.fromString(node.path("performanceId").asText());
      UUID catId = UUID.fromString(node.path("categoryId").asText());
      responseObserver.onNext(
          toStruct(validateTargetHandler.handle(new ValidateCatalogTargetQuery(perfId, catId))));
      responseObserver.onCompleted();
    } catch (PerformanceNotFoundException ex) {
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

  private void handlePolicy(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID perfId = UUID.fromString(node.path("performanceId").asText());
      responseObserver.onNext(
          toStruct(getPerformanceHandler.handle(new GetPerformanceQuery(perfId))));
      responseObserver.onCompleted();
    } catch (PerformanceNotFoundException ex) {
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
