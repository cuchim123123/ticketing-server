package ticketing.campaign.modules.campaign.infrastructure.grpc;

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
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.campaign.modules.campaign.application.exceptions.CampaignNotFoundException;
import ticketing.campaign.modules.campaign.application.queries.getcampaign.GetCampaignHandler;
import ticketing.campaign.modules.campaign.application.queries.getcampaign.GetCampaignQuery;
import ticketing.campaign.modules.campaign.application.queries.listcampaignoffers.ListCampaignOffersHandler;
import ticketing.campaign.modules.campaign.application.queries.listcampaignoffers.ListCampaignOffersQuery;

/**
 * Production Netty HTTP/2 gRPC server implementing {@code
 * ticketing.campaign.v1.CampaignInternalService}.
 */
public final class CampaignGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(CampaignGrpcServer.class);
  public static final String SERVICE_NAME = "ticketing.campaign.v1.CampaignInternalService";

  public static final MethodDescriptor<Struct, Struct> GET_CAMPAIGN_POLICY =
      unaryMethod(SERVICE_NAME, "GetCampaignPolicy");
  public static final MethodDescriptor<Struct, Struct> LIST_CAMPAIGN_OFFERS =
      unaryMethod(SERVICE_NAME, "ListCampaignOffers");

  private final int port;
  private final GetCampaignHandler getCampaignHandler;
  private final ListCampaignOffersHandler listCampaignOffersHandler;
  private final ObjectMapper objectMapper;
  private Server server;

  public CampaignGrpcServer(
      int port,
      GetCampaignHandler getCampaignHandler,
      ListCampaignOffersHandler listCampaignOffersHandler,
      ObjectMapper objectMapper) {
    this.port = port;
    this.getCampaignHandler =
        Objects.requireNonNull(getCampaignHandler, "getCampaignHandler required");
    this.listCampaignOffersHandler =
        Objects.requireNonNull(listCampaignOffersHandler, "listCampaignOffersHandler required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  @PostConstruct
  public void start() throws IOException {
    ServerServiceDefinition def =
        ServerServiceDefinition.builder(SERVICE_NAME)
            .addMethod(GET_CAMPAIGN_POLICY, ServerCalls.asyncUnaryCall(this::handleGetCampaign))
            .addMethod(LIST_CAMPAIGN_OFFERS, ServerCalls.asyncUnaryCall(this::handleListOffers))
            .build();
    this.server =
        NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port))
            .addService(def)
            .build()
            .start();
    LOGGER.info("CampaignGrpcServer listening on 127.0.0.1:{}", server.getPort());
  }

  @PreDestroy
  public void stop() {
    if (server != null) {
      server.shutdown();
    }
  }

  private void handleGetCampaign(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID campaignId = UUID.fromString(node.path("campaignId").asText());
      responseObserver.onNext(
          toStruct(getCampaignHandler.handle(new GetCampaignQuery(campaignId, true, Set.of()))));
      responseObserver.onCompleted();
    } catch (CampaignNotFoundException ex) {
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

  private void handleListOffers(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID campaignId = UUID.fromString(node.path("campaignId").asText());
      responseObserver.onNext(
          toStruct(
              listCampaignOffersHandler.handle(
                  new ListCampaignOffersQuery(campaignId, true, Set.of()))));
      responseObserver.onCompleted();
    } catch (CampaignNotFoundException ex) {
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
