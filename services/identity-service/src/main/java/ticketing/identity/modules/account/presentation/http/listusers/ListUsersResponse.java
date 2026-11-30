package ticketing.identity.modules.account.presentation.http.listusers;

import java.util.List;
import ticketing.identity.modules.account.application.models.UserSummary;

public record ListUsersResponse(List<UserSummary> users) {
  public ListUsersResponse {
    users = List.copyOf(users);
  }
}
