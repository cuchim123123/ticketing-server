package ticketing.campaign.modules.campaign.presentation.http.configurecampaignoffer;

import jakarta.validation.Valid;
import java.net.URI;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.campaign.modules.campaign.application.commands.configurecampaignoffer.ConfigureCampaignOfferCommand;
import ticketing.campaign.modules.campaign.application.commands.configurecampaignoffer.ConfigureCampaignOfferHandler;
import ticketing.campaign.modules.campaign.application.commands.configurecampaignoffer.ConfigureCampaignOfferResult;

@RestController
public final class ConfigureCampaignOfferController {
  private final ConfigureCampaignOfferHandler handler;

  public ConfigureCampaignOfferController(ConfigureCampaignOfferHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/admin/campaigns/{id}/offers")
  public ResponseEntity<ConfigureCampaignOfferResponse> configure(
      @PathVariable("id") UUID campaignId, @Valid @RequestBody ConfigureCampaignOfferRequest req) {
    ConfigureCampaignOfferResult result =
        handler.handle(
            new ConfigureCampaignOfferCommand(
                campaignId,
                req.performanceId(),
                req.categoryId(),
                req.priceAmount(),
                req.currency(),
                req.inventorySourceType(),
                req.requestedAllocationQuantity(),
                req.quantityCap()));
    return ResponseEntity.created(
            URI.create("/api/v1/admin/campaign-offers/" + result.offer().offerId()))
        .body(new ConfigureCampaignOfferResponse(result.offer()));
  }
}
