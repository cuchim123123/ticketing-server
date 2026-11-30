package ticketing.admission.modules.waitingroom.presentation.http.bindgrant;

import jakarta.validation.Valid;
import java.security.Principal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.admission.modules.waitingroom.application.commands.bindgrant.BindGrantCommand;
import ticketing.admission.modules.waitingroom.application.commands.bindgrant.BindGrantHandler;

@RestController
public final class BindGrantController {
  private final BindGrantHandler handler;

  public BindGrantController(BindGrantHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/admission/grants/{grantId}/bindings")
  public ResponseEntity<BindGrantResponse> bind(
      @PathVariable("grantId") UUID grantId,
      Principal principal,
      @Valid @RequestBody BindGrantRequest request) {
    var res =
        handler.handle(
            new BindGrantCommand(
                grantId,
                UUID.fromString(principal.getName()),
                request.performanceId(),
                request.laneId()));
    return ResponseEntity.ok(
        new BindGrantResponse(
            res.bindingId(),
            res.grantId(),
            res.performanceId(),
            res.laneId(),
            res.bindingGeneration(),
            res.status(),
            res.signedEvidence(),
            res.expiresAt()));
  }
}
