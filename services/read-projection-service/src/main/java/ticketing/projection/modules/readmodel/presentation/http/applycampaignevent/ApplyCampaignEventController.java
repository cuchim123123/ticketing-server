package ticketing.projection.modules.readmodel.presentation.http.applycampaignevent;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventResult;

@RestController
public final class ApplyCampaignEventController {
  private final ApplyCampaignEventHandler handler;

  public ApplyCampaignEventController(ApplyCampaignEventHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/projections/events/campaign")
  public ResponseEntity<ApplyCampaignEventResponse> apply(
      @Valid @RequestBody ApplyCampaignEventRequest request) {
    ApplyCampaignEventResult res =
        handler.handle(
            new ApplyCampaignEventCommand(
                request.eventId(),
                request.campaignId(),
                request.catalogEventId(),
                request.name(),
                request.visibility(),
                request.status(),
                request.revision()));
    return ResponseEntity.ok(
        new ApplyCampaignEventResponse(
            res.campaignId(),
            res.applied(),
            res.privacyPurged(),
            res.staleOrBlocked(),
            res.activeGeneration()));
  }
}
