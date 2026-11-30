package ticketing.identity.modules.account.presentation.http.listusers;

import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.account.application.queries.listusers.ListUsersHandler;
import ticketing.identity.modules.account.application.queries.listusers.ListUsersQuery;
import ticketing.identity.modules.account.application.queries.listusers.ListUsersResult;

@RestController
public final class ListUsersController {
  private final ListUsersHandler handler;

  public ListUsersController(ListUsersHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @GetMapping("/api/v1/admin/users")
  public ResponseEntity<ListUsersResponse> listUsers() {
    ListUsersResult result = handler.handle(new ListUsersQuery());
    return ResponseEntity.ok(new ListUsersResponse(result.users()));
  }
}
