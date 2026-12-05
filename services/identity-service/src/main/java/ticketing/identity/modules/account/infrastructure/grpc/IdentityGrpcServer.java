package ticketing.identity.modules.account.infrastructure.grpc;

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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.contracts.identity.v1.ExportUsersSnapshotRequest;
import ticketing.contracts.identity.v1.ExportUsersSnapshotResponse;
import ticketing.contracts.identity.v1.GetUserEligibilityRequest;
import ticketing.contracts.identity.v1.GetUserEligibilityResponse;
import ticketing.contracts.identity.v1.IdentityInternalServiceGrpc;
import ticketing.contracts.identity.v1.IssueAuthorizationLeaseRequest;
import ticketing.contracts.identity.v1.IssueAuthorizationLeaseResponse;
import ticketing.contracts.identity.v1.UserSnapshotItem;
import ticketing.contracts.identity.v1.ValidateCustomerGroupsRequest;
import ticketing.contracts.identity.v1.ValidateCustomerGroupsResponse;
import ticketing.identity.modules.account.application.commands.issueauthorizationlease.IssueAuthorizationLeaseCommand;
import ticketing.identity.modules.account.application.commands.issueauthorizationlease.IssueAuthorizationLeaseHandler;
import ticketing.identity.modules.account.application.commands.issueauthorizationlease.IssueAuthorizationLeaseResult;
import ticketing.identity.modules.account.application.exceptions.UserNotFoundException;
import ticketing.identity.modules.account.application.models.UserSummary;
import ticketing.identity.modules.account.application.ports.outbound.AccountReadPort;

/**
 * Production typed Netty HTTP/2 gRPC server generated from {@code
 * contracts/grpc/proto/identity/v1/identity_internal.proto}. Exposes PII-free eligibility,
 * customer-group validation, authorization leases, and paginated user snapshots with configurable
 * bind address and internal caller token authentication.
 */
public final class IdentityGrpcServer {
  private static final Logger LOGGER = LoggerFactory.getLogger(IdentityGrpcServer.class);
  public static final Metadata.Key<String> INTERNAL_TOKEN_HEADER =
      Metadata.Key.of("x-internal-service-token", Metadata.ASCII_STRING_MARSHALLER);

  private final String bindAddress;
  private final int port;
  private final String internalAuthToken;
  private final AccountReadPort accountReadPort;
  private final IssueAuthorizationLeaseHandler leaseHandler;
  private final Function<List<UUID>, List<UUID>> missingGroupsResolver;
  private Server server;

  public IdentityGrpcServer(
      String bindAddress,
      int port,
      String internalAuthToken,
      AccountReadPort accountReadPort,
      IssueAuthorizationLeaseHandler leaseHandler,
      Function<List<UUID>, List<UUID>> missingGroupsResolver) {
    this.bindAddress =
        bindAddress != null && !bindAddress.isBlank() ? bindAddress.trim() : "127.0.0.1";
    this.port = port;
    this.internalAuthToken = internalAuthToken == null ? "" : internalAuthToken.trim();
    this.accountReadPort = Objects.requireNonNull(accountReadPort, "accountReadPort required");
    this.leaseHandler = Objects.requireNonNull(leaseHandler, "leaseHandler required");
    this.missingGroupsResolver =
        Objects.requireNonNull(missingGroupsResolver, "missingGroupsResolver required");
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
    LOGGER.info("IdentityGrpcServer listening on {}:{}", bindAddress, server.getPort());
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

  private final class ServiceImpl
      extends IdentityInternalServiceGrpc.IdentityInternalServiceImplBase {
    @Override
    public void getUserEligibility(
        GetUserEligibilityRequest request,
        StreamObserver<GetUserEligibilityResponse> responseObserver) {
      try {
        UUID userId = UUID.fromString(request.getUserId());
        UserSummary user =
            accountReadPort
                .findSummaryById(userId)
                .orElseThrow(() -> new UserNotFoundException(userId));
        Set<UUID> groupIds = accountReadPort.findActiveGroupIdsByUserId(userId);
        // Strictly PII-free: email and displayName are never returned on internal gRPC.
        GetUserEligibilityResponse.Builder resp =
            GetUserEligibilityResponse.newBuilder()
                .setUserId(user.userId().toString())
                .setActive("ACTIVE".equalsIgnoreCase(user.status()))
                .setEligibilityVersion(user.eligibilityVersion())
                .addAllRoles(user.roles().stream().sorted().toList());
        for (UUID gid : groupIds.stream().sorted().toList()) {
          resp.addCustomerGroupIds(gid.toString());
        }
        responseObserver.onNext(resp.build());
        responseObserver.onCompleted();
      } catch (UserNotFoundException ex) {
        responseObserver.onError(
            Status.NOT_FOUND.withDescription(ex.getMessage()).asRuntimeException());
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void validateCustomerGroups(
        ValidateCustomerGroupsRequest request,
        StreamObserver<ValidateCustomerGroupsResponse> responseObserver) {
      try {
        List<UUID> requestedIds = new ArrayList<>(request.getCustomerGroupIdsCount());
        for (String raw : request.getCustomerGroupIdsList()) {
          requestedIds.add(UUID.fromString(raw));
        }
        List<UUID> missingOrInactive = missingGroupsResolver.apply(requestedIds);
        ValidateCustomerGroupsResponse.Builder resp =
            ValidateCustomerGroupsResponse.newBuilder()
                .setAllValidAndActive(missingOrInactive.isEmpty());
        for (UUID missing : missingOrInactive) {
          resp.addMissingOrInactiveGroupIds(missing.toString());
        }
        responseObserver.onNext(resp.build());
        responseObserver.onCompleted();
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void issueAuthorizationLease(
        IssueAuthorizationLeaseRequest request,
        StreamObserver<IssueAuthorizationLeaseResponse> responseObserver) {
      try {
        UUID userId = UUID.fromString(request.getUserId());
        UUID campaignId =
            request.getCampaignId().isBlank() ? null : UUID.fromString(request.getCampaignId());
        String scope = request.getScope().isBlank() ? "RESERVE" : request.getScope();
        IssueAuthorizationLeaseResult result =
            leaseHandler.handle(new IssueAuthorizationLeaseCommand(userId, campaignId, scope));
        responseObserver.onNext(
            IssueAuthorizationLeaseResponse.newBuilder()
                .setLeaseToken(result.leaseToken())
                .setKeyId(result.keyId())
                .setEligibilityVersion(result.eligibilityVersion())
                .setIssuedAt(result.issuedAt().toString())
                .setExpiresAt(result.expiresAt().toString())
                .build());
        responseObserver.onCompleted();
      } catch (UserNotFoundException ex) {
        responseObserver.onError(
            Status.NOT_FOUND.withDescription(ex.getMessage()).asRuntimeException());
      } catch (IllegalArgumentException ex) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
      }
    }

    @Override
    public void exportUsersSnapshot(
        ExportUsersSnapshotRequest request,
        StreamObserver<ExportUsersSnapshotResponse> responseObserver) {
      int pageSize = request.getPageSize() > 0 ? Math.min(request.getPageSize(), 500) : 100;
      String cursor = request.getCursor() == null ? "" : request.getCursor().trim();
      List<UserSummary> all =
          accountReadPort.listAllSummaries().stream()
              .sorted(Comparator.comparing(u -> u.userId().toString()))
              .filter(u -> cursor.isBlank() || u.userId().toString().compareTo(cursor) > 0)
              .toList();
      int count = Math.min(pageSize, all.size());
      List<UserSummary> page = all.subList(0, count);
      ExportUsersSnapshotResponse.Builder resp = ExportUsersSnapshotResponse.newBuilder();
      long watermark = 0L;
      for (UserSummary user : page) {
        watermark = Math.max(watermark, user.eligibilityVersion());
        Set<UUID> groups = accountReadPort.findActiveGroupIdsByUserId(user.userId());
        UserSnapshotItem.Builder item =
            UserSnapshotItem.newBuilder()
                .setUserId(user.userId().toString())
                .setStatus(user.status())
                .setEligibilityVersion(user.eligibilityVersion())
                .addAllRoles(user.roles().stream().sorted().toList());
        for (UUID gid : groups.stream().sorted().toList()) {
          item.addCustomerGroupIds(gid.toString());
        }
        resp.addItems(item.build());
      }
      if (all.size() > count && !page.isEmpty()) {
        resp.setNextCursor(page.getLast().userId().toString());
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
