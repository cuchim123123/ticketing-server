package ticketing.admission.modules.waitingroom.infrastructure.gateway;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import com.google.protobuf.util.JsonFormat;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ClientCalls;
import java.io.IOException;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.admission.modules.waitingroom.application.ports.outbound.InventoryBindingGatewayPort;

/**
 * Production gRPC client calling {@code
 * ticketing.inventory.v1.InventoryInternalService/ManageGrantBinding} over Netty HTTP/2 to
 * atomically install or revoke permit bindings inside Inventory's target Redis Cluster lane.
 */
public final class GrpcInventoryBindingGateway
    implements InventoryBindingGatewayPort, AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(GrpcInventoryBindingGateway.class);

  private static final MethodDescriptor<Struct, Struct> MANAGE_GRANT_BINDING =
      MethodDescriptor.<Struct, Struct>newBuilder()
          .setType(MethodDescriptor.MethodType.UNARY)
          .setFullMethodName(
              MethodDescriptor.generateFullMethodName(
                  "ticketing.inventory.v1.InventoryInternalService", "ManageGrantBinding"))
          .setRequestMarshaller(ProtoUtils.marshaller(Struct.getDefaultInstance()))
          .setResponseMarshaller(ProtoUtils.marshaller(Struct.getDefaultInstance()))
          .build();

  private final ManagedChannel channel;
  private final ObjectMapper objectMapper;

  public GrpcInventoryBindingGateway(String host, int port, ObjectMapper objectMapper) {
    this.channel = NettyChannelBuilder.forAddress(host, port).usePlaintext().build();
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required");
  }

  @Override
  public boolean installBinding(
      UUID performanceId, int laneId, String bindingKey, String operationId) {
    Struct req = buildRequest(performanceId, laneId, bindingKey, operationId, false);
    try {
      Struct resp =
          ClientCalls.blockingUnaryCall(
              channel,
              MANAGE_GRANT_BINDING,
              CallOptions.DEFAULT.withDeadlineAfter(3, TimeUnit.SECONDS),
              req);
      String json = JsonFormat.printer().omittingInsignificantWhitespace().print(resp);
      JsonNode node = objectMapper.readTree(json);
      String outcome = node.path("outcome").asText("");
      return "INSTALLED".equals(outcome) || "ACTIVE".equals(outcome);
    } catch (StatusRuntimeException | IOException ex) {
      LOGGER.warn(
          "gRPC installBinding failed perf={} lane={}: {}", performanceId, laneId, ex.getMessage());
      return false;
    }
  }

  @Override
  public String revokeBinding(
      UUID performanceId, int laneId, String bindingKey, String operationId) {
    Struct req = buildRequest(performanceId, laneId, bindingKey, operationId, true);
    try {
      Struct resp =
          ClientCalls.blockingUnaryCall(
              channel,
              MANAGE_GRANT_BINDING,
              CallOptions.DEFAULT.withDeadlineAfter(3, TimeUnit.SECONDS),
              req);
      String json = JsonFormat.printer().omittingInsignificantWhitespace().print(resp);
      JsonNode node = objectMapper.readTree(json);
      String outcome = node.path("outcome").asText("UNKNOWN");
      if ("ALREADY_CONSUMED".equals(outcome) || "UNUSED_REVOKED".equals(outcome)) {
        return outcome;
      }
      return "UNKNOWN";
    } catch (StatusRuntimeException | IOException ex) {
      LOGGER.warn(
          "gRPC revokeBinding failed/ambiguous perf={} lane={}: {}",
          performanceId,
          laneId,
          ex.getMessage());
      return "UNKNOWN";
    }
  }

  @Override
  public void close() {
    channel.shutdown();
  }

  private static Struct buildRequest(
      UUID performanceId, int laneId, String bindingKey, String operationId, boolean revoke) {
    return Struct.newBuilder()
        .putFields("operationId", Value.newBuilder().setStringValue(operationId).build())
        .putFields(
            "performanceId", Value.newBuilder().setStringValue(performanceId.toString()).build())
        .putFields("laneId", Value.newBuilder().setNumberValue(laneId).build())
        .putFields("revoke", Value.newBuilder().setBoolValue(revoke).build())
        .putFields("bindingKey", Value.newBuilder().setStringValue(bindingKey).build())
        .build();
  }
}
