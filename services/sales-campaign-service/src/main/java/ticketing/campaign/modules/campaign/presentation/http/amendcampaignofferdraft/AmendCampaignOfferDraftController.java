package ticketing.campaign.modules.campaign.presentation.http.amendcampaignofferdraft;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.campaign.modules.campaign.application.commands.amendcampaignofferdraft.AmendCampaignOfferDraftCommand;
import ticketing.campaign.modules.campaign.application.commands.amendcampaignofferdraft.AmendCampaignOfferDraftHandler;

@RestController
public final class AmendCampaignOfferDraftController {
  private final AmendCampaignOfferDraftHandler handler;

  public AmendCampaignOfferDraftController(AmendCampaignOfferDraftHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PatchMapping("/api/v1/admin/campaign-offers/{id}")
  public AmendCampaignOfferDraftResponse amend(
      @PathVariable("id") UUID offerId, @Valid @RequestBody AmendCampaignOfferDraftRequest req) {
    return new AmendCampaignOfferDraftResponse(
        handler
            .handle(
                new AmendCampaignOfferDraftCommand(
                    offerId,
                    req.priceAmount(),
                    req.currency(),
                    req.inventorySourceType(),
                    req.requestedAllocationQuantity(),
                    req.quantityCap(),
                    req.status()))
            .offer());
  }
}
