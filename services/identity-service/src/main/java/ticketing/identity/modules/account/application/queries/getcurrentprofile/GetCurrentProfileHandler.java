package ticketing.identity.modules.account.application.queries.getcurrentprofile;

import java.util.Objects;
import java.util.stream.Collectors;
import ticketing.identity.modules.account.application.exceptions.UserNotFoundException;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;
import ticketing.identity.modules.account.domain.valueobjects.UserId;

public final class GetCurrentProfileHandler {
  private final UserRepository users;

  public GetCurrentProfileHandler(UserRepository users) {
    this.users = Objects.requireNonNull(users, "users must not be null");
  }

  public GetCurrentProfileResult handle(GetCurrentProfileQuery query) {
    Objects.requireNonNull(query, "query must not be null");
    User user =
        users
            .findById(new UserId(query.userId()))
            .orElseThrow(() -> new UserNotFoundException(query.userId()));
    return new GetCurrentProfileResult(
        user.id().value(),
        user.email().value(),
        user.displayName().value(),
        user.status().name(),
        user.roles().stream().map(RoleCode::name).collect(Collectors.toSet()),
        user.eligibilityVersion());
  }
}
