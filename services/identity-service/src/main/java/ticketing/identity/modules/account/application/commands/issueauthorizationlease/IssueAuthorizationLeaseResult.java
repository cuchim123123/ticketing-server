package ticketing.identity.modules.account.application.commands.issueauthorizationlease;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record IssueAuthorizationLeaseResult(
    String leaseToken,
    String keyId,
    long eligibilityVersion,
    Set<UUID> groupIds,
    Instant issuedAt,
    Instant expiresAt) {
  public IssueAuthorizationLeaseResult {
    groupIds = Set.copyOf(groupIds);
  }
}
