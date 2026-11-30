package ticketing.identity.modules.account.presentation.http.updateprofile;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.account.application.commands.updateprofile.UpdateProfileCommand;
import ticketing.identity.modules.account.application.commands.updateprofile.UpdateProfileHandler;
import ticketing.identity.modules.account.application.commands.updateprofile.UpdateProfileResult;

@RestController
public final class UpdateProfileController {
  private final UpdateProfileHandler handler;

  public UpdateProfileController(UpdateProfileHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @PatchMapping("/api/v1/users/me")
  public ResponseEntity<UpdateProfileResponse> updateProfile(
      Authentication authentication, @Valid @RequestBody UpdateProfileRequest request) {
    UUID userId = UUID.fromString(authentication.getName());
    UpdateProfileResult result =
        handler.handle(new UpdateProfileCommand(userId, request.displayName()));
    return ResponseEntity.ok(
        new UpdateProfileResponse(
            result.userId(), result.email(), result.displayName(), result.version()));
  }
}
