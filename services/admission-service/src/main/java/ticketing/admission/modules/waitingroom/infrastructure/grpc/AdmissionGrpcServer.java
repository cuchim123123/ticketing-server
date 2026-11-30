package ticketing.admission.modules.waitingroom.infrastructure.grpc;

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
import java.time.Clock;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.admission.modules.waitingroom.application.models.CustomerQueueStatusView;
import ticketing.admission.modules.waitingroom.application.models.PublicRoomSnapshotView;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomReadPort;

/**
 * Production Netty HTTP/2 gRPC server implementing {@code
 * ticketing.admission.v1.AdmissionInternalService} ({@code
 * contracts/grpc/proto/admission/v1/admission_internal.proto}).
 */
public final class AdmissionGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(AdmissionGrpcServer.class);
  public static final String SERVICE_NAME = "ticketing.admission.v1.AdmissionInternalService";

  public static final MethodDescriptor<Struct, Struct> RESOLVE_GRANT_BINDING =
      unaryMethod(SERVICE_NAME, "ResolveGrantBinding");
  public static final MethodDescriptor<Struct, Struct> GET_CAMPAIGN_ADMISSION_SUMMARY =
      unaryMethod(SERVICE_NAME, "GetCampaignAdmissionSummary");
  public static final MethodDescriptor<Struct, Struct> EXPORT_ADMISSION_SNAPSHOT =
      unaryMethod(SERVICE_NAME, "ExportAdmissionSnapshot");

  private final int port;
  private final WaitingRoomReadPort readPort;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private Server server;

  public AdmissionGrpcServer(
      int port, WaitingRoomReadPort readPort, ObjectMapper objectMapper, Clock clock) {
    this.port = port;
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  @PostConstruct
  public void start() throws IOException {
    ServerServiceDefinition def =
        ServerServiceDefinition.builder(SERVICE_NAME)
            .addMethod(
                RESOLVE_GRANT_BINDING, ServerCalls.asyncUnaryCall(this::handleResolveGrantBinding))
            .addMethod(
                GET_CAMPAIGN_ADMISSION_SUMMARY,
                ServerCalls.asyncUnaryCall(this::handleCampaignSummary))
            .addMethod(
                EXPORT_ADMISSION_SNAPSHOT, ServerCalls.asyncUnaryCall(this::handleCampaignSummary))
            .build();
    this.server =
        NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port))
            .addService(def)
            .build()
            .start();
    LOGGER.info("AdmissionGrpcServer listening on 127.0.0.1:{}", server.getPort());
  }

  @PreDestroy
  public void stop() {
    if (server != null) {
      server.shutdown();
    }
  }

  private void handleResolveGrantBinding(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID campaignId = UUID.fromString(node.path("campaignId").asText());
      UUID customerId = UUID.fromString(node.path("customerId").asText());
      Optional<CustomerQueueStatusView> view =
          readPort.findCustomerStatus(campaignId, customerId, clock.instant());
      if (view.isEmpty()) {
        responseObserver.onError(
            Status.NOT_FOUND.withDescription("Queue status not found").asRuntimeException());
        return;
      }
      responseObserver.onNext(toStruct(view.get()));
      responseObserver.onCompleted();
    } catch (IllegalArgumentException ex) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
    } catch (IOException ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  private void handleCampaignSummary(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID campaignId = UUID.fromString(node.path("campaignId").asText());
      Optional<PublicRoomSnapshotView> view =
          readPort.findPublicSnapshot(campaignId, clock.instant());
      if (view.isEmpty()) {
        responseObserver.onError(
            Status.NOT_FOUND.withDescription("Waiting room not found").asRuntimeException());
        return;
      }
      responseObserver.onNext(toStruct(view.get()));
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
