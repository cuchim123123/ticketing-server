package ticketing.admission.modules.waitingroom.presentation.http.joinqueue;

import java.security.Principal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.admission.modules.waitingroom.application.commands.joinqueue.JoinQueueCommand;
import ticketing.admission.modules.waitingroom.application.commands.joinqueue.JoinQueueHandler;

@RestController
public final class JoinQueueController {
  private final JoinQueueHandler handler;

  public JoinQueueController(JoinQueueHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/waiting-rooms/{campaignId}/entries")
  public ResponseEntity<JoinQueueResponse> join(
      @PathVariable("campaignId") UUID campaignId, Principal principal) {
    var res =
        handler.handle(new JoinQueueCommand(campaignId, UUID.fromString(principal.getName())));
    return ResponseEntity.status(res.existingEntry() ? HttpStatus.OK : HttpStatus.CREATED)
        .body(
            new JoinQueueResponse(
                res.entryId(),
                res.campaignId(),
                res.status(),
                res.prequeueMember(),
                res.assignedRank(),
                res.existingEntry(),
                res.joinedAt()));
  }
}
