package ticketing.payment.modules.payment.presentation.http.authorizesaferelease;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.payment.modules.payment.application.commands.authorizesaferelease.AuthorizeSafeReleaseCommand;
import ticketing.payment.modules.payment.application.commands.authorizesaferelease.AuthorizeSafeReleaseHandler;
import ticketing.payment.modules.payment.application.commands.authorizesaferelease.AuthorizeSafeReleaseResult;

@RestController
public final class AuthorizeSafeReleaseController {
  private final AuthorizeSafeReleaseHandler handler;

  public AuthorizeSafeReleaseController(AuthorizeSafeReleaseHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/bookings/{bookingId}/release-authorization")
  public ResponseEntity<AuthorizeSafeReleaseResponse> authorize(
      @PathVariable UUID bookingId,
      @RequestBody(required = false) AuthorizeSafeReleaseRequest request) {
    AuthorizeSafeReleaseResult res =
        handler.handle(
            new AuthorizeSafeReleaseCommand(bookingId, request == null ? null : request.reason()));
    return ResponseEntity.ok(
        new AuthorizeSafeReleaseResponse(
            res.bookingId(),
            res.authorized(),
            res.releaseAuthorizationId(),
            res.denialReason(),
            res.evaluatedAt()));
  }
}
