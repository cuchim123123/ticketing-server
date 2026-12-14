package ticketing.identity.modules.account.presentation.http.suspenduser;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.account.application.commands.suspenduser.SuspendUserCommand;
import ticketing.identity.modules.account.application.commands.suspenduser.SuspendUserHandler;
import ticketing.identity.modules.account.application.commands.suspenduser.SuspendUserResult;

@RestController
public final class SuspendUserController {
  private final SuspendUserHandler handler;

  public SuspendUserController(SuspendUserHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @PostMapping("/api/v1/admin/users/{id}/suspend")
  public ResponseEntity<SuspendUserResponse> suspendUser(
      @PathVariable("id") UUID userId, @RequestBody(required = false) SuspendUserRequest request) {
    String reason = request == null ? null : request.reason();
    SuspendUserResult result = handler.handle(new SuspendUserCommand(userId, reason));
    return ResponseEntity.ok(
        new SuspendUserResponse(result.userId(), result.status(), result.eligibilityVersion()));
  }
}
