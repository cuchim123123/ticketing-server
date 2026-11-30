package ticketing.identity.modules.account.presentation.http.revokesession;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.account.application.commands.revokesession.RevokeSessionCommand;
import ticketing.identity.modules.account.application.commands.revokesession.RevokeSessionHandler;

@RestController
public final class RevokeSessionController {
  private final RevokeSessionHandler handler;

  public RevokeSessionController(RevokeSessionHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @PostMapping("/api/v1/auth/logout")
  public ResponseEntity<Void> logout(@Valid @RequestBody RevokeSessionRequest request) {
    handler.handle(new RevokeSessionCommand(request.refreshToken()));
    return ResponseEntity.noContent().build();
  }
}
