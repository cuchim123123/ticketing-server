package ticketing.identity.modules.account.presentation.http.getcurrentprofile;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.account.application.queries.getcurrentprofile.GetCurrentProfileHandler;
import ticketing.identity.modules.account.application.queries.getcurrentprofile.GetCurrentProfileQuery;
import ticketing.identity.modules.account.application.queries.getcurrentprofile.GetCurrentProfileResult;

@RestController
public final class GetCurrentProfileController {
  private final GetCurrentProfileHandler handler;

  public GetCurrentProfileController(GetCurrentProfileHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @GetMapping("/api/v1/users/me")
  public ResponseEntity<GetCurrentProfileResponse> getProfile(Authentication authentication) {
    UUID userId = UUID.fromString(authentication.getName());
    GetCurrentProfileResult result = handler.handle(new GetCurrentProfileQuery(userId));
    return ResponseEntity.ok(
        new GetCurrentProfileResponse(
            result.userId(),
            result.email(),
            result.displayName(),
            result.status(),
            result.roles(),
            result.eligibilityVersion()));
  }
}
