package ticketing.admission.modules.waitingroom.presentation.http.getmyqueuestatus;

import java.security.Principal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.admission.modules.waitingroom.application.queries.getmyqueuestatus.GetMyQueueStatusHandler;
import ticketing.admission.modules.waitingroom.application.queries.getmyqueuestatus.GetMyQueueStatusQuery;

@RestController
public final class GetMyQueueStatusController {
  private final GetMyQueueStatusHandler handler;

  public GetMyQueueStatusController(GetMyQueueStatusHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/waiting-rooms/{campaignId}/status")
  public ResponseEntity<GetMyQueueStatusResponse> getMyStatus(
      @PathVariable("campaignId") UUID campaignId, Principal principal) {
    var st =
        handler
            .handle(new GetMyQueueStatusQuery(campaignId, UUID.fromString(principal.getName())))
            .status();
    return ResponseEntity.ok(
        new GetMyQueueStatusResponse(
            st.entryId(),
            st.campaignId(),
            st.status(),
            st.assignedRank(),
            st.estimatedAhead(),
            st.recommendedPollSeconds(),
            st.grantId(),
            st.grantExpiresAt(),
            st.boundPerformanceId(),
            st.boundLaneId(),
            st.bindingGeneration(),
            st.bindingStatus(),
            st.signedBindingEvidence()));
  }
}
