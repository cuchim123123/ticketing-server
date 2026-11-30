package ticketing.campaign.modules.campaign.presentation.http.completecampaignactivation;

import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.campaign.modules.campaign.application.commands.completecampaignactivation.CompleteCampaignActivationCommand;
import ticketing.campaign.modules.campaign.application.commands.completecampaignactivation.CompleteCampaignActivationHandler;
import ticketing.campaign.modules.campaign.application.commands.completecampaignactivation.CompleteCampaignActivationResult;

@RestController
public final class CompleteCampaignActivationController {
  private final CompleteCampaignActivationHandler handler;

  public CompleteCampaignActivationController(CompleteCampaignActivationHandler handler) {
    this.handler = handler;
  }

  @PostMapping("/api/v1/internal/campaigns/{campaignId}/activation-ack")
  public ResponseEntity<CompleteCampaignActivationResponse> acknowledge(
      @PathVariable UUID campaignId,
      @Valid @RequestBody CompleteCampaignActivationRequest request) {
    CompleteCampaignActivationResult result =
        handler.handle(
            new CompleteCampaignActivationCommand(
                campaignId,
                request.revision(),
                request.participant(),
                request.messageId(),
                request.operationId()));
    return ResponseEntity.ok(
        new CompleteCampaignActivationResponse(
            result.campaignId(),
            result.status(),
            result.revision(),
            result.acknowledgedParticipants(),
            result.duplicateDelivery(),
            result.updatedAt()));
  }
}
