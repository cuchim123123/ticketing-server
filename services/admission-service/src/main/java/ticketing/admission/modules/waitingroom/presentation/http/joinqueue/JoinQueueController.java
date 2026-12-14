package ticketing.admission.modules.waitingroom.presentation.http.joinqueue;

import java.security.Principal;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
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
    Set<String> groups = Set.of();
    if (principal instanceof Authentication auth && auth.getDetails() instanceof Set<?> raw) {
      groups = raw.stream().map(String::valueOf).collect(Collectors.toUnmodifiableSet());
    }
    var res =
        handler.handle(
            new JoinQueueCommand(campaignId, UUID.fromString(principal.getName()), groups));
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
