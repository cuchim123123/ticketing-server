package ticketing.identity.modules.account.presentation.http.assignrole;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.account.application.commands.assignrole.AssignRoleCommand;
import ticketing.identity.modules.account.application.commands.assignrole.AssignRoleHandler;
import ticketing.identity.modules.account.application.commands.assignrole.AssignRoleResult;

@RestController
public final class AssignRoleController {
  private final AssignRoleHandler handler;

  public AssignRoleController(AssignRoleHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @PutMapping("/api/v1/admin/users/{id}/roles/{roleCode}")
  public ResponseEntity<AssignRoleResponse> assignRole(
      @PathVariable("id") UUID userId, @PathVariable("roleCode") String roleCode) {
    AssignRoleResult result = handler.handle(new AssignRoleCommand(userId, roleCode));
    return ResponseEntity.ok(
        new AssignRoleResponse(result.userId(), result.roles(), result.eligibilityVersion()));
  }
}
