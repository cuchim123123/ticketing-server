package ticketing.identity.modules.account.infrastructure.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import ticketing.contracts.identity.v1.ExportUsersSnapshotRequest;
import ticketing.contracts.identity.v1.ExportUsersSnapshotResponse;
import ticketing.contracts.identity.v1.GetUserEligibilityRequest;
import ticketing.contracts.identity.v1.GetUserEligibilityResponse;
import ticketing.contracts.identity.v1.IdentityInternalServiceGrpc;
import ticketing.contracts.identity.v1.IssueAuthorizationLeaseRequest;
import ticketing.contracts.identity.v1.IssueAuthorizationLeaseResponse;
import ticketing.contracts.identity.v1.ValidateCustomerGroupsRequest;
import ticketing.contracts.identity.v1.ValidateCustomerGroupsResponse;
import ticketing.identity.modules.account.application.commands.issueauthorizationlease.IssueAuthorizationLeaseHandler;
import ticketing.identity.modules.account.application.models.UserSummary;
import ticketing.identity.modules.account.application.ports.outbound.AccountReadPort;
import ticketing.identity.modules.account.application.ports.outbound.AuthorizationLeaseIssuer;

final class IdentityGrpcContractTest {
  @Test
  void servesGeneratedTypedProtobufContractWithAuthAndPiiFreeEligibility() throws Exception {
    UUID userId = UUID.randomUUID();
    UUID validGroup = UUID.randomUUID();
    UUID missingGroup = UUID.randomUUID();
    UUID campaignId = UUID.randomUUID();
    Instant now = Instant.parse("2026-12-01T10:00:00Z");

    AccountReadPort readPort =
        new AccountReadPort() {
          @Override
          public Optional<UserSummary> findSummaryById(UUID id) {
            if (!userId.equals(id)) {
              return Optional.empty();
            }
            return Optional.of(
                new UserSummary(
                    userId, "secret@example.com", "Alice PII", "ACTIVE", Set.of("CUSTOMER"), 3L));
          }

          @Override
          public List<UserSummary> listAllSummaries() {
            return List.of(findSummaryById(userId).orElseThrow());
          }

          @Override
          public Set<UUID> findActiveGroupIdsByUserId(UUID id) {
            return userId.equals(id) ? Set.of(validGroup) : Set.of();
          }
        };
    AuthorizationLeaseIssuer leaseIssuer =
        (uid, ver, groups, cid, scope, issuedAt) ->
            new AuthorizationLeaseIssuer.IssuedAuthorizationLease(
                "lease-token-xyz", "kid-1", ver, issuedAt, issuedAt.plusSeconds(15));
    IssueAuthorizationLeaseHandler leaseHandler =
        new IssueAuthorizationLeaseHandler(readPort, leaseIssuer, Clock.fixed(now, ZoneOffset.UTC));

    IdentityGrpcServer server =
        new IdentityGrpcServer(
            "127.0.0.1",
            0,
            "shared-internal-secret",
            readPort,
            leaseHandler,
            ids -> ids.stream().filter(id -> !validGroup.equals(id)).toList());
    server.start();
    ManagedChannel channel =
        NettyChannelBuilder.forAddress("127.0.0.1", server.listeningPort()).usePlaintext().build();
    try {
      // Unauthenticated call MUST be rejected with UNAUTHENTICATED
      IdentityInternalServiceGrpc.IdentityInternalServiceBlockingStub unauthStub =
          IdentityInternalServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(2, TimeUnit.SECONDS);
      StatusRuntimeException unauthEx =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  unauthStub.getUserEligibility(
                      GetUserEligibilityRequest.newBuilder().setUserId(userId.toString()).build()));
      assertEquals(Status.Code.UNAUTHENTICATED, unauthEx.getStatus().getCode());

      // Authenticated typed stub
      Metadata headers = new Metadata();
      headers.put(IdentityGrpcServer.INTERNAL_TOKEN_HEADER, "shared-internal-secret");
      IdentityInternalServiceGrpc.IdentityInternalServiceBlockingStub stub =
          IdentityInternalServiceGrpc.newBlockingStub(channel)
              .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
              .withDeadlineAfter(2, TimeUnit.SECONDS);

      GetUserEligibilityResponse elig =
          stub.getUserEligibility(
              GetUserEligibilityRequest.newBuilder().setUserId(userId.toString()).build());
      assertEquals(userId.toString(), elig.getUserId());
      assertTrue(elig.getActive());
      assertEquals(3L, elig.getEligibilityVersion());
      assertEquals(List.of("CUSTOMER"), elig.getRolesList());
      assertEquals(List.of(validGroup.toString()), elig.getCustomerGroupIdsList());
      assertFalse(elig.toString().contains("secret@example.com"));

      ValidateCustomerGroupsResponse validResp =
          stub.validateCustomerGroups(
              ValidateCustomerGroupsRequest.newBuilder()
                  .addCustomerGroupIds(validGroup.toString())
                  .addCustomerGroupIds(missingGroup.toString())
                  .build());
      assertFalse(validResp.getAllValidAndActive());
      assertEquals(List.of(missingGroup.toString()), validResp.getMissingOrInactiveGroupIdsList());

      IssueAuthorizationLeaseResponse lease =
          stub.issueAuthorizationLease(
              IssueAuthorizationLeaseRequest.newBuilder()
                  .setUserId(userId.toString())
                  .setCampaignId(campaignId.toString())
                  .setScope("RESERVE")
                  .build());
      assertEquals("lease-token-xyz", lease.getLeaseToken());

      ExportUsersSnapshotResponse snap =
          stub.exportUsersSnapshot(ExportUsersSnapshotRequest.newBuilder().setPageSize(10).build());
      assertEquals(1, snap.getItemsCount());
      assertEquals(3L, snap.getSnapshotWatermark());
    } finally {
      channel.shutdownNow();
      server.stop();
    }
  }
}
