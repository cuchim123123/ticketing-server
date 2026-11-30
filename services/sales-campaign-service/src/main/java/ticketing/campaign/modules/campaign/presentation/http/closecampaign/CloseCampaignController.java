package ticketing.campaign.modules.campaign.presentation.http.closecampaign;

import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.campaign.modules.campaign.application.commands.closecampaign.CloseCampaignCommand;
import ticketing.campaign.modules.campaign.application.commands.closecampaign.CloseCampaignHandler;
import ticketing.campaign.modules.campaign.application.commands.closecampaign.CloseCampaignResult;

@RestController
public final class CloseCampaignController {
  private final CloseCampaignHandler handler;

  public CloseCampaignController(CloseCampaignHandler handler) {
    this.handler = handler;
  }

  @PostMapping("/api/v1/admin/campaigns/{campaignId}/close")
  public ResponseEntity<CloseCampaignResponse> close(
      @PathVariable UUID campaignId, @RequestBody(required = false) CloseCampaignRequest request) {
    String reason = request == null ? null : request.reason();
    UUID opId = request == null ? null : request.operationId();
    CloseCampaignResult result = handler.handle(new CloseCampaignCommand(campaignId, reason, opId));
    return ResponseEntity.ok(
        new CloseCampaignResponse(
            result.campaignId(),
            result.status(),
            result.revision(),
            result.terminalClosed(),
            result.updatedAt()));
  }
}
