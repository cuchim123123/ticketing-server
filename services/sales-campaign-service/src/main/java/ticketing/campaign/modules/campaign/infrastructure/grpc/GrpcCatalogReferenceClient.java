package ticketing.campaign.modules.campaign.infrastructure.grpc;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.campaign.modules.campaign.application.ports.outbound.CatalogPolicyLookupPort;
import ticketing.contracts.catalog.v1.CatalogInternalServiceGrpc;
import ticketing.contracts.catalog.v1.GetPerformancePolicyRequest;
import ticketing.contracts.catalog.v1.GetPerformancePolicyResponse;
import ticketing.contracts.catalog.v1.ValidateReferencesRequest;
import ticketing.contracts.catalog.v1.ValidateReferencesResponse;

/**
 * Production typed Netty HTTP/2 gRPC client generated from {@code
 * contracts/grpc/proto/catalog/v1/catalog_internal.proto}, calling {@code
 * CatalogInternalService/ValidateEventPerformanceCategory} with bounded 2s deadline.
 */
public final class GrpcCatalogReferenceClient implements CatalogPolicyLookupPort {
  private static final Logger LOGGER = LoggerFactory.getLogger(GrpcCatalogReferenceClient.class);
  private static final Metadata.Key<String> INTERNAL_TOKEN_HEADER =
      Metadata.Key.of("x-internal-service-token", Metadata.ASCII_STRING_MARSHALLER);
  private static final long DEADLINE_SECONDS = 2L;

  private final ManagedChannel channel;
  private final String internalAuthToken;

  public GrpcCatalogReferenceClient(String host, int port, String internalAuthToken) {
    Objects.requireNonNull(host, "host required");
    this.internalAuthToken = internalAuthToken == null ? "" : internalAuthToken.trim();
    this.channel = NettyChannelBuilder.forAddress(host, port).usePlaintext().build();
  }

  public boolean validatePublishedCategory(UUID performanceId, UUID categoryId) {
    return validatePublishedCategory(null, performanceId, categoryId);
  }

  public boolean validatePublishedCategory(UUID eventId, UUID performanceId, UUID categoryId) {
    try {
      CatalogInternalServiceGrpc.CatalogInternalServiceBlockingStub stub =
          CatalogInternalServiceGrpc.newBlockingStub(channel);
      if (!internalAuthToken.isBlank()) {
        Metadata headers = new Metadata();
        headers.put(INTERNAL_TOKEN_HEADER, internalAuthToken);
        stub = stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
      }
      ValidateReferencesRequest.Builder req =
          ValidateReferencesRequest.newBuilder()
              .setPerformanceId(performanceId.toString())
              .setCategoryId(categoryId.toString());
      if (eventId != null) {
        req.setEventId(eventId.toString());
      }
      ValidateReferencesResponse resp =
          stub.withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS)
              .validateEventPerformanceCategory(req.build());
      return resp.getValid();
    } catch (StatusRuntimeException ex) {
      LOGGER.warn(
          "Catalog gRPC reference check failed perf={} cat={}: {}",
          performanceId,
          categoryId,
          ex.getStatus());
      return false;
    }
  }

  @Override
  public Optional<PerformancePolicyCutoffs> findPerformancePolicyCutoffs(UUID performanceId) {
    Objects.requireNonNull(performanceId, "performanceId required");
    try {
      CatalogInternalServiceGrpc.CatalogInternalServiceBlockingStub stub =
          CatalogInternalServiceGrpc.newBlockingStub(channel);
      if (!internalAuthToken.isBlank()) {
        Metadata headers = new Metadata();
        headers.put(INTERNAL_TOKEN_HEADER, internalAuthToken);
        stub = stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
      }
      GetPerformancePolicyResponse resp =
          stub.withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS)
              .getPerformancePolicy(
                  GetPerformancePolicyRequest.newBuilder()
                      .setPerformanceId(performanceId.toString())
                      .build());
      if (resp.getLastSellableAt().isBlank() || resp.getCheckInClosesAt().isBlank()) {
        return Optional.empty();
      }
      return Optional.of(
          new PerformancePolicyCutoffs(
              Instant.parse(resp.getLastSellableAt()), Instant.parse(resp.getCheckInClosesAt())));
    } catch (StatusRuntimeException | IllegalArgumentException ex) {
      LOGGER.warn(
          "Catalog gRPC performance policy lookup failed perf={}: {}",
          performanceId,
          ex.getMessage());
      return Optional.empty();
    }
  }

  @PreDestroy
  public void close() {
    channel.shutdown();
  }
}
