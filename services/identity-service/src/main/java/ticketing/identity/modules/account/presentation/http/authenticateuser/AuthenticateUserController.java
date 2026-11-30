package ticketing.identity.modules.account.presentation.http.authenticateuser;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.account.application.commands.authenticateuser.AuthenticateUserCommand;
import ticketing.identity.modules.account.application.commands.authenticateuser.AuthenticateUserHandler;
import ticketing.identity.modules.account.application.commands.authenticateuser.AuthenticateUserResult;

@RestController
public final class AuthenticateUserController {
  private final AuthenticateUserHandler handler;

  public AuthenticateUserController(AuthenticateUserHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @PostMapping("/api/v1/auth/login")
  public ResponseEntity<AuthenticateUserResponse> login(
      @Valid @RequestBody AuthenticateUserRequest request) {
    AuthenticateUserResult result =
        handler.handle(new AuthenticateUserCommand(request.email(), request.password()));
    return ResponseEntity.ok(
        new AuthenticateUserResponse(
            result.userId(),
            result.email(),
            result.displayName(),
            result.roles(),
            result.eligibilityVersion(),
            result.accessToken(),
            result.refreshToken(),
            result.expiresAt()));
  }
}
