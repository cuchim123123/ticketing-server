package ticketing.campaign.modules.campaign.infrastructure.grpc;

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
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Production Netty HTTP/2 gRPC client calling {@code
 * ticketing.catalog.v1.CatalogInternalService/ValidateEventPerformanceCategory} on
 * event-catalog-service.
 */
public final class GrpcCatalogReferenceClient {
  private static final Logger LOGGER = LoggerFactory.getLogger(GrpcCatalogReferenceClient.class);
  private static final MethodDescriptor<Struct, Struct> VALIDATE_REFERENCES =
      MethodDescriptor.<Struct, Struct>newBuilder()
          .setType(MethodDescriptor.MethodType.UNARY)
          .setFullMethodName(
              MethodDescriptor.generateFullMethodName(
                  "ticketing.catalog.v1.CatalogInternalService",
                  "ValidateEventPerformanceCategory"))
          .setRequestMarshaller(ProtoUtils.marshaller(Struct.getDefaultInstance()))
          .setResponseMarshaller(ProtoUtils.marshaller(Struct.getDefaultInstance()))
          .build();

  private final ManagedChannel channel;
  private final ObjectMapper objectMapper;

  public GrpcCatalogReferenceClient(String host, int port, ObjectMapper objectMapper) {
    Objects.requireNonNull(host, "host required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.channel = NettyChannelBuilder.forAddress(host, port).usePlaintext().build();
  }

  public boolean validatePublishedCategory(UUID performanceId, UUID categoryId) {
    try {
      Struct req =
          Struct.newBuilder()
              .putFields(
                  "performanceId",
                  Value.newBuilder().setStringValue(performanceId.toString()).build())
              .putFields(
                  "categoryId", Value.newBuilder().setStringValue(categoryId.toString()).build())
              .build();
      Struct resp =
          ClientCalls.blockingUnaryCall(
              channel,
              VALIDATE_REFERENCES,
              CallOptions.DEFAULT.withDeadlineAfter(3, TimeUnit.SECONDS),
              req);
      JsonNode json =
          objectMapper.readTree(JsonFormat.printer().omittingInsignificantWhitespace().print(resp));
      return json.path("valid").asBoolean(false);
    } catch (StatusRuntimeException | IOException ex) {
      LOGGER.warn(
          "Catalog gRPC reference check failed perf={} cat={}: {}",
          performanceId,
          categoryId,
          ex.getMessage());
      return false;
    }
  }

  @PreDestroy
  public void close() {
    channel.shutdown();
  }
}
