package ticketing.identity.modules.account.presentation.http.removerole;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.account.application.commands.removerole.RemoveRoleCommand;
import ticketing.identity.modules.account.application.commands.removerole.RemoveRoleHandler;
import ticketing.identity.modules.account.application.commands.removerole.RemoveRoleResult;

@RestController
public final class RemoveRoleController {
  private final RemoveRoleHandler handler;

  public RemoveRoleController(RemoveRoleHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @DeleteMapping("/api/v1/admin/users/{id}/roles/{roleCode}")
  public ResponseEntity<RemoveRoleResponse> removeRole(
      @PathVariable("id") UUID userId, @PathVariable("roleCode") String roleCode) {
    RemoveRoleResult result = handler.handle(new RemoveRoleCommand(userId, roleCode));
    return ResponseEntity.ok(
        new RemoveRoleResponse(result.userId(), result.roles(), result.eligibilityVersion()));
  }
}
