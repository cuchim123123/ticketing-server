package ticketing.inventoryreservation.modules.inventory.presentation.http.releasereservation;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationResult;

@RestController
public final class ReleaseReservationController {
  private final ReleaseReservationHandler handler;

  public ReleaseReservationController(ReleaseReservationHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/inventory/reservations/{reservationId}/release")
  public ResponseEntity<ReleaseReservationResponse> release(
      @PathVariable("reservationId") UUID reservationId,
      @Valid @RequestBody ReleaseReservationRequest request) {
    ReleaseReservationResult res =
        handler.execute(
            new ReleaseReservationCommand(
                request.operationId(),
                request.performanceId(),
                request.laneId(),
                reservationId,
                request.releaseAuthorizationId(),
                request.stillSellable()));
    return ResponseEntity.ok(
        new ReleaseReservationResponse(
            res.operationId(), res.reservationId(), res.status(), res.epoch(), res.sequence()));
  }
}
