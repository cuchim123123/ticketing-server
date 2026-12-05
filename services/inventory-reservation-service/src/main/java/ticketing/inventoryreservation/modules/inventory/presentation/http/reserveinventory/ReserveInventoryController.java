package ticketing.inventoryreservation.modules.inventory.presentation.http.reserveinventory;

import jakarta.validation.Valid;
import java.security.Principal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryResult;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;

@RestController
public final class ReserveInventoryController {
  private final ReserveInventoryHandler handler;

  public ReserveInventoryController(ReserveInventoryHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/reservations")
  public ResponseEntity<ReserveInventoryResponse> reserve(
      Principal principal,
      @RequestHeader("Idempotency-Key") String idempotencyKey,
      @RequestHeader(value = "X-Authorization-Lease", required = false) String authLeaseJwt,
      @Valid @RequestBody ReserveInventoryRequest request) {
    UUID customerId = UUID.fromString(principal.getName());
    var items =
        request.items().stream()
            .map(i -> new RequestedItem(i.offerId(), i.offerVersion(), i.quantity()))
            .toList();
    ReserveInventoryResult result =
        handler.execute(
            new ReserveInventoryCommand(
                customerId,
                request.campaignId(),
                request.performanceId(),
                idempotencyKey,
                items,
                request.authLeaseExpiresAt(),
                request.permitBindingKey(),
                request.permitExpiresAt(),
                null,
                authLeaseJwt));
    var lines =
        result.lines().stream()
            .map(
                l ->
                    new ReserveInventoryResponse.Line(
                        l.offerId(),
                        l.categoryId(),
                        l.quantity(),
                        l.unitPriceMinorUnits(),
                        l.currency(),
                        l.sourceType()))
            .toList();
    HttpStatus status =
        result.outcome() == ReserveOutcome.HELD ? HttpStatus.CREATED : HttpStatus.ACCEPTED;
    return ResponseEntity.status(status)
        .body(
            new ReserveInventoryResponse(
                result.outcome().name(),
                result.replayed(),
                result.reservationId(),
                result.operationId(),
                result.laneId(),
                result.epoch(),
                result.sequence(),
                result.acceptedAt(),
                result.checkoutDeadline(),
                lines));
  }
}
