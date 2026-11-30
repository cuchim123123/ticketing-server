package ticketing.identity.modules.account.application.queries.listusers;

import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;
import ticketing.identity.modules.account.application.models.UserSummary;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;

public final class ListUsersHandler {
  private final UserRepository users;

  public ListUsersHandler(UserRepository users) {
    this.users = Objects.requireNonNull(users, "users must not be null");
  }

  public ListUsersResult handle(ListUsersQuery query) {
    Objects.requireNonNull(query, "query must not be null");
    List<UserSummary> items =
        users.findAll().stream()
            .map(
                user ->
                    new UserSummary(
                        user.id().value(),
                        user.email().value(),
                        user.displayName().value(),
                        user.status().name(),
                        user.roles().stream().map(RoleCode::name).collect(Collectors.toSet()),
                        user.eligibilityVersion()))
            .toList();
    return new ListUsersResult(items);
  }
}
