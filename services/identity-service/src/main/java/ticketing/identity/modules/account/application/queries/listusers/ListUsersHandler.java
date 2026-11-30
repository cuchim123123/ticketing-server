package ticketing.identity.modules.account.application.queries.listusers;

import java.util.Objects;
import ticketing.identity.modules.account.application.ports.outbound.AccountReadPort;

public final class ListUsersHandler {
  private final AccountReadPort accountReadPort;

  public ListUsersHandler(AccountReadPort accountReadPort) {
    this.accountReadPort =
        Objects.requireNonNull(accountReadPort, "accountReadPort must not be null");
  }

  public ListUsersResult handle(ListUsersQuery query) {
    Objects.requireNonNull(query, "query must not be null");
    return new ListUsersResult(accountReadPort.listAllSummaries());
  }
}
