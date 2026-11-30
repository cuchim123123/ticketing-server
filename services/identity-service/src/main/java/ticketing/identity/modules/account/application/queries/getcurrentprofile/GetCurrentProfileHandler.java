package ticketing.identity.modules.account.application.queries.getcurrentprofile;

import java.util.Objects;
import ticketing.identity.modules.account.application.exceptions.UserNotFoundException;
import ticketing.identity.modules.account.application.models.UserSummary;
import ticketing.identity.modules.account.application.ports.outbound.AccountReadPort;

public final class GetCurrentProfileHandler {
  private final AccountReadPort accountReadPort;

  public GetCurrentProfileHandler(AccountReadPort accountReadPort) {
    this.accountReadPort =
        Objects.requireNonNull(accountReadPort, "accountReadPort must not be null");
  }

  public GetCurrentProfileResult handle(GetCurrentProfileQuery query) {
    Objects.requireNonNull(query, "query must not be null");
    UserSummary summary =
        accountReadPort
            .findSummaryById(query.userId())
            .orElseThrow(() -> new UserNotFoundException(query.userId()));
    return new GetCurrentProfileResult(
        summary.userId(),
        summary.email(),
        summary.displayName(),
        summary.status(),
        summary.roles(),
        summary.eligibilityVersion());
  }
}
