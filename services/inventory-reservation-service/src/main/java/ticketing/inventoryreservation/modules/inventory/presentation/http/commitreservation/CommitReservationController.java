package ticketing.inventoryreservation.modules.inventory.presentation.http.commitreservation;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationResult;

@RestController
public final class CommitReservationController {
  private final CommitReservationHandler handler;

  public CommitReservationController(CommitReservationHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/inventory/reservations/{reservationId}/commit")
  public ResponseEntity<CommitReservationResponse> commit(
      @PathVariable("reservationId") UUID reservationId,
      @Valid @RequestBody CommitReservationRequest request) {
    CommitReservationResult res =
        handler.execute(
            new CommitReservationCommand(
                request.operationId(), request.performanceId(), request.laneId(), reservationId));
    return ResponseEntity.ok(
        new CommitReservationResponse(
            res.operationId(), res.reservationId(), res.status(), res.epoch(), res.sequence()));
  }
}
