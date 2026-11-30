package ticketing.identity.modules.account.infrastructure.grpc;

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
import ticketing.identity.modules.account.application.commands.issueauthorizationlease.IssueAuthorizationLeaseCommand;
import ticketing.identity.modules.account.application.commands.issueauthorizationlease.IssueAuthorizationLeaseHandler;
import ticketing.identity.modules.account.application.queries.getcurrentprofile.GetCurrentProfileHandler;
import ticketing.identity.modules.account.application.queries.getcurrentprofile.GetCurrentProfileQuery;
import ticketing.identity.modules.account.application.queries.listusers.ListUsersHandler;
import ticketing.identity.modules.account.application.queries.listusers.ListUsersQuery;

/**
 * Production Netty HTTP/2 gRPC server implementing {@code
 * ticketing.identity.v1.IdentityInternalService} ({@code
 * contracts/grpc/proto/identity/v1/identity_internal.proto}).
 */
public final class IdentityGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(IdentityGrpcServer.class);
  public static final String SERVICE_NAME = "ticketing.identity.v1.IdentityInternalService";

  public static final MethodDescriptor<Struct, Struct> GET_USER_ELIGIBILITY =
      unaryMethod(SERVICE_NAME, "GetUserEligibility");
  public static final MethodDescriptor<Struct, Struct> ISSUE_AUTHORIZATION_LEASE =
      unaryMethod(SERVICE_NAME, "IssueAuthorizationLease");
  public static final MethodDescriptor<Struct, Struct> EXPORT_USERS_SNAPSHOT =
      unaryMethod(SERVICE_NAME, "ExportUsersSnapshot");

  private final int port;
  private final GetCurrentProfileHandler profileHandler;
  private final IssueAuthorizationLeaseHandler leaseHandler;
  private final ListUsersHandler listUsersHandler;
  private final ObjectMapper objectMapper;
  private Server server;

  public IdentityGrpcServer(
      int port,
      GetCurrentProfileHandler profileHandler,
      IssueAuthorizationLeaseHandler leaseHandler,
      ListUsersHandler listUsersHandler,
      ObjectMapper objectMapper) {
    this.port = port;
    this.profileHandler = Objects.requireNonNull(profileHandler, "profileHandler required");
    this.leaseHandler = Objects.requireNonNull(leaseHandler, "leaseHandler required");
    this.listUsersHandler = Objects.requireNonNull(listUsersHandler, "listUsersHandler required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  @PostConstruct
  public void start() throws IOException {
    ServerServiceDefinition def =
        ServerServiceDefinition.builder(SERVICE_NAME)
            .addMethod(GET_USER_ELIGIBILITY, ServerCalls.asyncUnaryCall(this::handleEligibility))
            .addMethod(ISSUE_AUTHORIZATION_LEASE, ServerCalls.asyncUnaryCall(this::handleLease))
            .addMethod(EXPORT_USERS_SNAPSHOT, ServerCalls.asyncUnaryCall(this::handleExportUsers))
            .build();
    this.server =
        NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port))
            .addService(def)
            .build()
            .start();
    LOGGER.info("IdentityGrpcServer listening on 127.0.0.1:{}", server.getPort());
  }

  @PreDestroy
  public void stop() {
    if (server != null) {
      server.shutdown();
    }
  }

  private void handleEligibility(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID userId = UUID.fromString(node.path("userId").asText());
      responseObserver.onNext(toStruct(profileHandler.handle(new GetCurrentProfileQuery(userId))));
      responseObserver.onCompleted();
    } catch (IllegalArgumentException ex) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
    } catch (IOException ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  private void handleLease(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      JsonNode node = toJsonNode(request);
      UUID userId = UUID.fromString(node.path("userId").asText());
      UUID campaignId =
          node.hasNonNull("campaignId") ? UUID.fromString(node.get("campaignId").asText()) : null;
      String scope = node.path("scope").asText("RESERVE");
      responseObserver.onNext(
          toStruct(
              leaseHandler.handle(new IssueAuthorizationLeaseCommand(userId, campaignId, scope))));
      responseObserver.onCompleted();
    } catch (IllegalArgumentException ex) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
    } catch (IOException ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  private void handleExportUsers(Struct request, StreamObserver<Struct> responseObserver) {
    try {
      responseObserver.onNext(toStruct(listUsersHandler.handle(new ListUsersQuery())));
      responseObserver.onCompleted();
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
