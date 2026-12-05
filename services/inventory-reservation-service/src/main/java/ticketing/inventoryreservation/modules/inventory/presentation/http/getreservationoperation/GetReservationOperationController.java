package ticketing.inventoryreservation.modules.inventory.presentation.http.getreservationoperation;

import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.inventoryreservation.modules.inventory.application.queries.getreservationoperation.GetReservationOperationHandler;
import ticketing.inventoryreservation.modules.inventory.application.queries.getreservationoperation.GetReservationOperationQuery;

@RestController
public final class GetReservationOperationController {
  private final GetReservationOperationHandler handler;

  public GetReservationOperationController(GetReservationOperationHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/reservations/operations/{operationId}")
  public ResponseEntity<GetReservationOperationResponse> getOperation(
      @PathVariable("operationId") String operationId) {
    var op = handler.execute(new GetReservationOperationQuery(operationId)).operation();

    var lines =
        op.lines().stream()
            .map(
                l ->
                    new GetReservationOperationResponse.Line(
                        l.offerId(),
                        l.categoryId(),
                        l.quantity(),
                        l.unitPriceMinorUnits(),
                        l.currency(),
                        l.sourceType()))
            .toList();
    return ResponseEntity.ok(
        new GetReservationOperationResponse(
            op.operationId(),
            op.reservationId(),
            op.performanceId(),
            op.laneId(),
            op.epoch(),
            op.sequence(),
            op.status(),
            op.durableJournaled(),
            op.acceptedAt(),
            op.checkoutDeadline(),
            lines));
  }
}
