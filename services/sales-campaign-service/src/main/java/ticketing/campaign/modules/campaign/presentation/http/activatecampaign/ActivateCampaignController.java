package ticketing.campaign.modules.campaign.presentation.http.activatecampaign;

import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.campaign.modules.campaign.application.commands.activatecampaign.ActivateCampaignCommand;
import ticketing.campaign.modules.campaign.application.commands.activatecampaign.ActivateCampaignHandler;
import ticketing.campaign.modules.campaign.application.commands.activatecampaign.ActivateCampaignResult;

@RestController
public final class ActivateCampaignController {
  private final ActivateCampaignHandler handler;

  public ActivateCampaignController(ActivateCampaignHandler handler) {
    this.handler = handler;
  }

  @PostMapping("/api/v1/admin/campaigns/{campaignId}/activate")
  public ResponseEntity<ActivateCampaignResponse> activate(
      @PathVariable UUID campaignId,
      @RequestBody(required = false) ActivateCampaignRequest request) {
    UUID opId = request == null ? null : request.operationId();
    ActivateCampaignResult result = handler.handle(new ActivateCampaignCommand(campaignId, opId));
    return ResponseEntity.status(HttpStatus.ACCEPTED)
        .body(
            new ActivateCampaignResponse(
                result.campaignId(),
                result.status(),
                result.revision(),
                result.operationId(),
                result.requiredParticipants(),
                result.updatedAt()));
  }
}
