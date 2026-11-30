package ticketing.campaign.modules.campaign.presentation.http.amendcampaigndraft;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.campaign.modules.campaign.application.commands.amendcampaigndraft.AmendCampaignDraftCommand;
import ticketing.campaign.modules.campaign.application.commands.amendcampaigndraft.AmendCampaignDraftHandler;

@RestController
public final class AmendCampaignDraftController {
  private final AmendCampaignDraftHandler handler;

  public AmendCampaignDraftController(AmendCampaignDraftHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PatchMapping("/api/v1/admin/campaigns/{id}")
  public AmendCampaignDraftResponse amend(
      @PathVariable("id") UUID campaignId, @Valid @RequestBody AmendCampaignDraftRequest req) {
    return new AmendCampaignDraftResponse(
        handler
            .handle(
                new AmendCampaignDraftCommand(
                    campaignId,
                    req.name(),
                    req.visibility(),
                    req.eligibleCustomerGroupIds(),
                    req.startsAt(),
                    req.endsAt(),
                    req.admissionMode(),
                    req.queueOrderPolicy(),
                    req.prequeueOpensAt(),
                    req.permitTtlSeconds(),
                    req.customerLimit()))
            .campaign());
  }
}
