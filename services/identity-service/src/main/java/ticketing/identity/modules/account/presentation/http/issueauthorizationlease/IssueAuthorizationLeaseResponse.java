package ticketing.identity.modules.account.presentation.http.issueauthorizationlease;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record IssueAuthorizationLeaseResponse(
    String leaseToken,
    String keyId,
    long eligibilityVersion,
    Set<UUID> groupIds,
    Instant issuedAt,
    Instant expiresAt) {
  public IssueAuthorizationLeaseResponse {
    groupIds = Set.copyOf(groupIds);
  }
}
