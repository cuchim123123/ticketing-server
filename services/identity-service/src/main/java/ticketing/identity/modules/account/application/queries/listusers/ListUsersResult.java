package ticketing.identity.modules.account.application.queries.listusers;

import java.util.List;
import ticketing.identity.modules.account.application.models.UserSummary;

public record ListUsersResult(List<UserSummary> users) {
  public ListUsersResult {
    users = List.copyOf(users);
  }
}
