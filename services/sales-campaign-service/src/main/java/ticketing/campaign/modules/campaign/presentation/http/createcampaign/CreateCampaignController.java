package ticketing.campaign.modules.campaign.presentation.http.createcampaign;

import jakarta.validation.Valid;
import java.net.URI;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.campaign.modules.campaign.application.commands.createcampaign.CreateCampaignCommand;
import ticketing.campaign.modules.campaign.application.commands.createcampaign.CreateCampaignHandler;
import ticketing.campaign.modules.campaign.application.commands.createcampaign.CreateCampaignResult;

@RestController
public final class CreateCampaignController {
  private final CreateCampaignHandler handler;

  public CreateCampaignController(CreateCampaignHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/admin/events/{id}/campaigns")
  public ResponseEntity<CreateCampaignResponse> create(
      @PathVariable("id") UUID eventId, @Valid @RequestBody CreateCampaignRequest req) {
    CreateCampaignResult result =
        handler.handle(
            new CreateCampaignCommand(
                eventId,
                req.name(),
                req.visibility(),
                req.eligibleCustomerGroupIds(),
                req.startsAt(),
                req.endsAt(),
                req.admissionMode(),
                req.queueOrderPolicy(),
                req.prequeueOpensAt(),
                req.permitTtlSeconds(),
                req.customerLimit()));
    return ResponseEntity.created(URI.create("/api/v1/campaigns/" + result.campaign().campaignId()))
        .body(new CreateCampaignResponse(result.campaign()));
  }
}
