package ticketing.campaign.modules.campaign.infrastructure.grpc;

import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;
import ticketing.campaign.modules.campaign.application.models.SalesCampaignView;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignReadPort;
import ticketing.contracts.campaign.v1.CampaignInternalServiceGrpc;
import ticketing.contracts.campaign.v1.EffectiveOffer;
import ticketing.contracts.campaign.v1.ExportCampaignSnapshotRequest;
import ticketing.contracts.campaign.v1.ExportCampaignSnapshotResponse;
import ticketing.contracts.campaign.v1.GetEffectiveCampaignRequest;
import ticketing.contracts.campaign.v1.GetEffectiveCampaignResponse;
import ticketing.contracts.campaign.v1.ListEffectivePerformanceOffersRequest;
import ticketing.contracts.campaign.v1.ListEffectivePerformanceOffersResponse;

/**
 * Production typed Netty HTTP/2 gRPC server generated from {@code
 * contracts/grpc/proto/campaign/v1/campaign_internal.proto}.
 */
public final class CampaignGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(CampaignGrpcServer.class);
  public static final Metadata.Key<String> INTERNAL_TOKEN_HEADER =
      Metadata.Key.of("x-internal-service-token", Metadata.ASCII_STRING_MARSHALLER);

  private final String bindAddress;
  private final int port;
  private final String internalAuthToken;
  private final CampaignReadPort campaignReadPort;
  private Server server;

  public CampaignGrpcServer(
      String bindAddress, int port, String internalAuthToken, CampaignReadPort campaignReadPort) {
    this.bindAddress =
        bindAddress != null && !bindAddress.isBlank() ? bindAddress.trim() : "127.0.0.1";
    this.port = port;
    this.internalAuthToken = internalAuthToken == null ? "" : internalAuthToken.trim();
    this.campaignReadPort = Objects.requireNonNull(campaignReadPort, "campaignReadPort required");
  }

  @PostConstruct
  public void start() throws IOException {
    NettyServerBuilder builder =
        NettyServerBuilder.forAddress(new InetSocketAddress(bindAddress, port))
            .addService(new ServiceImpl());
    if (!internalAuthToken.isBlank()) {
      builder.intercept(new InternalTokenAuthInterceptor(internalAuthToken));
    }
    this.server = builder.build().start();
    LOGGER.info("CampaignGrpcServer listening on {}:{}", bindAddress, server.getPort());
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

  private static GetEffectiveCampaignResponse toProtoCampaign(SalesCampaignView view) {
    GetEffectiveCampaignResponse.Builder b =
        GetEffectiveCampaignResponse.newBuilder()
            .setCampaignId(view.campaignId().toString())
            .setEventId(view.eventId().toString())
            .setName(view.name())
            .setVisibility(view.visibility())
            .setStartsAt(view.startsAt().toString())
            .setEndsAt(view.endsAt().toString())
            .setAdmissionMode(view.admissionMode())
            .setQueueOrderPolicy(view.queueOrderPolicy() == null ? "" : view.queueOrderPolicy())
            .setPrequeueOpensAt(
                view.prequeueOpensAt() == null ? "" : view.prequeueOpensAt().toString())
            .setPermitTtlSeconds(view.permitTtlSeconds())
            .setCustomerLimit(view.customerLimit())
            .setStatus(view.status())
            .setEffectiveRevision(view.revision());
    if (view.eligibleCustomerGroupIds() != null) {
      for (UUID gid : view.eligibleCustomerGroupIds().stream().sorted().toList()) {
        b.addEligibleCustomerGroupIds(gid.toString());
      }
    }
    for (CampaignOfferView offer : view.offers()) {
      b.addOffers(toProtoOffer(offer));
    }
    return b.build();
  }

  private static EffectiveOffer toProtoOffer(CampaignOfferView offer) {
    return EffectiveOffer.newBuilder()
        .setOfferId(offer.offerId().toString())
        .setCampaignId(offer.campaignId().toString())
        .setPerformanceId(offer.performanceId().toString())
        .setCategoryId(offer.categoryId().toString())
        .setPriceAmount(offer.priceAmount())
        .setCurrency(offer.currency())
        .setInventorySourceType(offer.inventorySourceType())
        .setRequestedAllocationQuantity(
            offer.requestedAllocationQuantity() == null ? 0 : offer.requestedAllocationQuantity())
        .setQuantityCap(offer.quantityCap() == null ? 0 : offer.quantityCap())
        .setStatus(offer.status())
        .setVersion(offer.version())
        .build();
  }

  private final class ServiceImpl
      extends CampaignInternalServiceGrpc.CampaignInternalServiceImplBase {
    @Override
    public void getEffectiveCampaign(
        GetEffectiveCampaignRequest request,
        StreamObserver<GetEffectiveCampaignResponse> responseObserver) {
      try {
        UUID campaignId = UUID.fromString(request.getCampaignId());
        Optional<SalesCampaignView> view =
            campaignReadPort.findVisibleCampaignById(campaignId, true, Set.of());
        if (view.isEmpty()) {
          responseObserver.onError(
              Status.NOT_FOUND
                  .withDescription("Campaign not found: " + campaignId)
                  .asRuntimeException());
          return;
        }
        responseObserver.onNext(toProtoCampaign(view.get()));
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void listEffectivePerformanceOffers(
        ListEffectivePerformanceOffersRequest request,
        StreamObserver<ListEffectivePerformanceOffersResponse> responseObserver) {
      try {
        UUID performanceId = UUID.fromString(request.getPerformanceId());
        List<CampaignOfferView> offers =
            campaignReadPort.listEffectiveOffersByPerformanceId(performanceId);
        ListEffectivePerformanceOffersResponse.Builder resp =
            ListEffectivePerformanceOffersResponse.newBuilder();
        for (CampaignOfferView offer : offers) {
          resp.addOffers(toProtoOffer(offer));
        }
        responseObserver.onNext(resp.build());
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void exportCampaignSnapshot(
        ExportCampaignSnapshotRequest request,
        StreamObserver<ExportCampaignSnapshotResponse> responseObserver) {
      int pageSize = request.getPageSize() > 0 ? Math.min(request.getPageSize(), 500) : 100;
      String cursor = request.getCursor() == null ? "" : request.getCursor().trim();
      List<SalesCampaignView> filtered =
          campaignReadPort.listAllCampaignViews().stream()
              .sorted(Comparator.comparing(c -> c.campaignId().toString()))
              .filter(c -> cursor.isBlank() || c.campaignId().toString().compareTo(cursor) > 0)
              .toList();
      int count = Math.min(pageSize, filtered.size());
      List<SalesCampaignView> page = filtered.subList(0, count);
      ExportCampaignSnapshotResponse.Builder resp = ExportCampaignSnapshotResponse.newBuilder();
      long watermark = 0L;
      for (SalesCampaignView c : page) {
        watermark = Math.max(watermark, c.revision());
        resp.addCampaigns(toProtoCampaign(c));
      }
      if (filtered.size() > count && !page.isEmpty()) {
        resp.setNextCursor(page.getLast().campaignId().toString());
      }
      resp.setSnapshotWatermark(watermark);
      responseObserver.onNext(resp.build());
      responseObserver.onCompleted();
    }
  }

  private static final class InternalTokenAuthInterceptor implements ServerInterceptor {
    private final byte[] expectedBytes;

    InternalTokenAuthInterceptor(String expectedToken) {
      this.expectedBytes = expectedToken.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
        ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
      String provided = headers.get(INTERNAL_TOKEN_HEADER);
      if (provided == null
          || !MessageDigest.isEqual(expectedBytes, provided.getBytes(StandardCharsets.UTF_8))) {
        call.close(
            Status.UNAUTHENTICATED.withDescription("Missing or invalid internal gRPC caller token"),
            new Metadata());
        return new ServerCall.Listener<>() {};
      }
      return next.startCall(call, headers);
    }
  }
}
