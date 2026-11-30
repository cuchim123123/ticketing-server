package ticketing.admission.modules.waitingroom.presentation.http.openwaitingroom;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.admission.modules.waitingroom.application.commands.openwaitingroom.OpenWaitingRoomCommand;
import ticketing.admission.modules.waitingroom.application.commands.openwaitingroom.OpenWaitingRoomHandler;

@RestController
public final class OpenWaitingRoomController {
  private final OpenWaitingRoomHandler handler;

  public OpenWaitingRoomController(OpenWaitingRoomHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/admin/admission/waiting-rooms")
  public ResponseEntity<OpenWaitingRoomResponse> open(
      @Valid @RequestBody OpenWaitingRoomRequest request) {
    var res =
        handler.handle(
            new OpenWaitingRoomCommand(
                request.campaignId(),
                request.queueOrderPolicy(),
                request.prequeueOpensAt(),
                request.salesStartsAt(),
                request.salesEndsAt(),
                request.permitTtlSeconds()));
    return ResponseEntity.status(HttpStatus.CREATED)
        .body(new OpenWaitingRoomResponse(res.campaignId(), res.status(), res.queueOrderPolicy()));
  }
}
