package ticketing.identity.modules.account.presentation.http.refreshsession;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.account.application.commands.refreshsession.RefreshSessionCommand;
import ticketing.identity.modules.account.application.commands.refreshsession.RefreshSessionHandler;
import ticketing.identity.modules.account.application.commands.refreshsession.RefreshSessionResult;

@RestController
public final class RefreshSessionController {
  private final RefreshSessionHandler handler;

  public RefreshSessionController(RefreshSessionHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @PostMapping("/api/v1/auth/refresh")
  public ResponseEntity<RefreshSessionResponse> refresh(
      @Valid @RequestBody RefreshSessionRequest request) {
    RefreshSessionResult result = handler.handle(new RefreshSessionCommand(request.refreshToken()));
    return ResponseEntity.ok(
        new RefreshSessionResponse(
            result.accessToken(), result.refreshToken(), result.expiresAt()));
  }
}
