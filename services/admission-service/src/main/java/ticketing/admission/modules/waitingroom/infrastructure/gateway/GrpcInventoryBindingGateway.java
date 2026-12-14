package ticketing.admission.modules.waitingroom.infrastructure.gateway;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import java.time.Instant;
import java.util.Collection;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.admission.modules.waitingroom.application.ports.outbound.InventoryBindingGatewayPort;
import ticketing.admission.modules.waitingroom.domain.valueobjects.CapacitySignals;
import ticketing.contracts.inventory.v1.GetCapacitySignalRequest;
import ticketing.contracts.inventory.v1.GetCapacitySignalResponse;
import ticketing.contracts.inventory.v1.InventoryInternalServiceGrpc;
import ticketing.contracts.inventory.v1.ManageGrantBindingRequest;
import ticketing.contracts.inventory.v1.ManageGrantBindingResponse;

/**
 * Production typed Netty HTTP/2 gRPC client generated from {@code
 * contracts/grpc/proto/inventory/v1/inventory_internal.proto}, calling {@code
 * InventoryInternalService/ManageGrantBinding} with bounded 2s deadline.
 */
public final class GrpcInventoryBindingGateway
    implements InventoryBindingGatewayPort, AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(GrpcInventoryBindingGateway.class);
  private static final Metadata.Key<String> INTERNAL_TOKEN_HEADER =
      Metadata.Key.of("x-internal-service-token", Metadata.ASCII_STRING_MARSHALLER);
  private static final long DEADLINE_SECONDS = 2L;

  private final ManagedChannel channel;
  private final String internalAuthToken;

  public GrpcInventoryBindingGateway(String host, int port, String internalAuthToken) {
    Objects.requireNonNull(host, "host required");
    this.internalAuthToken = internalAuthToken == null ? "" : internalAuthToken.trim();
    this.channel = NettyChannelBuilder.forAddress(host, port).usePlaintext().build();
  }

  @Override
  public boolean installBinding(
      UUID performanceId, int laneId, String bindingKey, String operationId) {
    return installBinding(performanceId, laneId, bindingKey, operationId, null, null, null);
  }

  @Override
  public boolean installBinding(
      UUID performanceId,
      int laneId,
      String bindingKey,
      String operationId,
      UUID customerId,
      UUID campaignId,
      Instant expiresAt) {
    try {
      ManageGrantBindingRequest.Builder req =
          ManageGrantBindingRequest.newBuilder()
              .setOperationId(operationId)
              .setPerformanceId(performanceId.toString())
              .setLaneId(laneId)
              .setRevoke(false)
              .setBindingKey(bindingKey);
      if (customerId != null) {
        req.setCustomerId(customerId.toString());
      }
      if (campaignId != null) {
        req.setCampaignId(campaignId.toString());
      }
      if (expiresAt != null) {
        req.setExpiresAtEpochMs(expiresAt.toEpochMilli());
      }
      ManageGrantBindingResponse resp = newStub().manageGrantBinding(req.build());
      String outcome = resp.getOutcome();
      return "INSTALLED".equals(outcome) || "ACTIVE".equals(outcome);
    } catch (StatusRuntimeException ex) {
      LOGGER.warn(
          "gRPC installBinding failed perf={} lane={}: {}", performanceId, laneId, ex.getStatus());
      return false;
    }
  }

  @Override
  public String revokeBinding(
      UUID performanceId, int laneId, String bindingKey, String operationId) {
    try {
      ManageGrantBindingResponse resp =
          newStub()
              .manageGrantBinding(
                  ManageGrantBindingRequest.newBuilder()
                      .setOperationId(operationId)
                      .setPerformanceId(performanceId.toString())
                      .setLaneId(laneId)
                      .setRevoke(true)
                      .setBindingKey(bindingKey)
                      .build());
      String outcome = resp.getOutcome();
      if ("ALREADY_CONSUMED".equals(outcome) || "UNUSED_REVOKED".equals(outcome)) {
        return outcome;
      }
      return "UNKNOWN";
    } catch (StatusRuntimeException ex) {
      LOGGER.warn(
          "gRPC revokeBinding failed/ambiguous perf={} lane={}: {}",
          performanceId,
          laneId,
          ex.getStatus());
      return "UNKNOWN";
    }
  }

  @Override
  public Optional<CapacitySignals> fetchCapacitySignals(
      Collection<UUID> performanceIds, int activeUnusedGrants) {
    if (performanceIds == null || performanceIds.isEmpty()) {
      return Optional.empty();
    }
    try {
      GetCapacitySignalRequest.Builder req = GetCapacitySignalRequest.newBuilder();
      for (UUID perfId : performanceIds) {
        if (perfId != null) {
          req.addPerformanceIds(perfId.toString());
        }
      }
      GetCapacitySignalResponse resp = newStub().getCapacitySignal(req.build());
      Instant measuredAt =
          resp.getMeasuredAtEpochMs() > 0L
              ? Instant.ofEpochMilli(resp.getMeasuredAtEpochMs())
              : Instant.EPOCH;
      return Optional.of(
          new CapacitySignals(
              measuredAt,
              resp.getP95ReserveLatencyMs(),
              resp.getMaxJournalLag(),
              resp.getAvailableStockEstimate(),
              Math.max(0, activeUnusedGrants),
              resp.getBackpressureActive() || resp.getAllFencedOrCancelled()));
    } catch (StatusRuntimeException ex) {
      LOGGER.warn("gRPC getCapacitySignal failed (fail closed): {}", ex.getStatus());
      return Optional.empty();
    }
  }

  private InventoryInternalServiceGrpc.InventoryInternalServiceBlockingStub newStub() {
    InventoryInternalServiceGrpc.InventoryInternalServiceBlockingStub stub =
        InventoryInternalServiceGrpc.newBlockingStub(channel);
    if (!internalAuthToken.isBlank()) {
      Metadata headers = new Metadata();
      headers.put(INTERNAL_TOKEN_HEADER, internalAuthToken);
      stub = stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
    }
    return stub.withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS);
  }

  @Override
  public void close() {
    channel.shutdown();
  }
}
