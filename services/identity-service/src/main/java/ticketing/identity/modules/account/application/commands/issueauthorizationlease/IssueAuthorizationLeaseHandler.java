package ticketing.identity.modules.account.application.commands.issueauthorizationlease;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import ticketing.identity.modules.account.application.exceptions.UserNotFoundException;
import ticketing.identity.modules.account.application.models.UserSummary;
import ticketing.identity.modules.account.application.ports.outbound.AccountReadPort;
import ticketing.identity.modules.account.application.ports.outbound.AuthorizationLeaseIssuer;
import ticketing.identity.modules.account.domain.exceptions.IdentityDomainException;

public final class IssueAuthorizationLeaseHandler {
  private final AccountReadPort accountReadPort;
  private final AuthorizationLeaseIssuer leaseIssuer;
  private final Clock clock;

  public IssueAuthorizationLeaseHandler(
      AccountReadPort accountReadPort, AuthorizationLeaseIssuer leaseIssuer, Clock clock) {
    this.accountReadPort = Objects.requireNonNull(accountReadPort, "accountReadPort required");
    this.leaseIssuer = Objects.requireNonNull(leaseIssuer, "leaseIssuer required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public IssueAuthorizationLeaseResult handle(IssueAuthorizationLeaseCommand command) {
    Objects.requireNonNull(command, "command required");
    Objects.requireNonNull(command.userId(), "userId required");
    Objects.requireNonNull(command.campaignId(), "campaignId required");
    String scope =
        command.scope() == null || command.scope().isBlank()
            ? "RESERVE"
            : command.scope().trim().toUpperCase(java.util.Locale.ROOT);
    UserSummary summary =
        accountReadPort
            .findSummaryById(command.userId())
            .orElseThrow(() -> new UserNotFoundException(command.userId()));
    if (!"ACTIVE".equals(summary.status())) {
      throw new IdentityDomainException("Suspended user cannot obtain reservation lease");
    }
    Set<UUID> groupIds = accountReadPort.findActiveGroupIdsByUserId(command.userId());
    Instant now = clock.instant();
    var issued =
        leaseIssuer.issueLease(
            command.userId(),
            summary.eligibilityVersion(),
            groupIds,
            command.campaignId(),
            scope,
            now);
    return new IssueAuthorizationLeaseResult(
        issued.leaseToken(),
        issued.keyId(),
        issued.eligibilityVersion(),
        groupIds,
        issued.issuedAt(),
        issued.expiresAt());
  }
}
