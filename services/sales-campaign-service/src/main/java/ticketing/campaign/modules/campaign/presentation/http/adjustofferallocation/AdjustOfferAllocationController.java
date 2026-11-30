package ticketing.campaign.modules.campaign.presentation.http.adjustofferallocation;

import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.campaign.modules.campaign.application.commands.adjustofferallocation.AdjustOfferAllocationCommand;
import ticketing.campaign.modules.campaign.application.commands.adjustofferallocation.AdjustOfferAllocationHandler;
import ticketing.campaign.modules.campaign.application.commands.adjustofferallocation.AdjustOfferAllocationResult;

@RestController
public final class AdjustOfferAllocationController {
  private final AdjustOfferAllocationHandler handler;

  public AdjustOfferAllocationController(AdjustOfferAllocationHandler handler) {
    this.handler = handler;
  }

  @PostMapping("/api/v1/admin/campaigns/{campaignId}/offers/{offerId}/allocation")
  public ResponseEntity<AdjustOfferAllocationResponse> adjust(
      @PathVariable UUID campaignId,
      @PathVariable UUID offerId,
      @Valid @RequestBody AdjustOfferAllocationRequest request) {
    AdjustOfferAllocationResult result =
        handler.handle(
            new AdjustOfferAllocationCommand(
                campaignId,
                offerId,
                request.requestedAllocationQuantity(),
                request.quantityCap(),
                request.chargeableConsumption(),
                request.operationId()));
    return ResponseEntity.ok(
        new AdjustOfferAllocationResponse(
            result.campaignId(),
            result.offerId(),
            result.revision(),
            result.inventorySourceType(),
            result.requestedAllocationQuantity(),
            result.quantityCap(),
            result.updatedAt()));
  }
}
