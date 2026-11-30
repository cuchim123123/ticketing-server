package ticketing.identity.modules.account.presentation.http.registeruser;

import jakarta.validation.Valid;
import java.net.URI;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.account.application.commands.registeruser.RegisterUserCommand;
import ticketing.identity.modules.account.application.commands.registeruser.RegisterUserHandler;
import ticketing.identity.modules.account.application.commands.registeruser.RegisterUserResult;

@RestController
public final class RegisterUserController {
  private final RegisterUserHandler handler;

  public RegisterUserController(RegisterUserHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @PostMapping("/api/v1/auth/register")
  public ResponseEntity<RegisterUserResponse> register(
      @Valid @RequestBody RegisterUserRequest request) {
    RegisterUserResult result =
        handler.handle(
            new RegisterUserCommand(request.email(), request.displayName(), request.password()));
    return ResponseEntity.created(URI.create("/api/v1/users/me"))
        .body(
            new RegisterUserResponse(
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
