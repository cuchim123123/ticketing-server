package ticketing.inventoryreservation.modules.inventory.application.queries.getreservationoperation;

import java.util.Objects;
import java.util.Optional;
import ticketing.inventoryreservation.modules.inventory.application.models.AuthenticatedCaller;
import ticketing.inventoryreservation.modules.inventory.application.models.OperationStatusView;
import ticketing.inventoryreservation.modules.inventory.application.models.ReservationLineView;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.CallerContextPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

public final class GetReservationOperationHandler {
  private final InventoryJournalStorePort journalStore;
  private final InventoryLaneEnginePort laneEngine;
  private final CallerContextPort callerContext;

  public GetReservationOperationHandler(
      InventoryJournalStorePort journalStore, InventoryLaneEnginePort laneEngine) {
    this(journalStore, laneEngine, null);
  }

  public GetReservationOperationHandler(
      InventoryJournalStorePort journalStore,
      InventoryLaneEnginePort laneEngine,
      CallerContextPort callerContext) {
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.callerContext = callerContext;
  }

  public GetReservationOperationResult execute(GetReservationOperationQuery query) {
    Objects.requireNonNull(query, "query required");
    Optional<ReservationSnapshot> journaled =
        journalStore.findJournaledOperation(query.operationId());
    if (journaled.isPresent()) {
      enforceObjectAuthorization(query, journaled.get());
      return new GetReservationOperationResult(toView(journaled.get(), true));
    }
    ReservationSnapshot live =
        laneEngine
            .findOperation(query.operationId())
            .orElseThrow(
                () ->
                    new InventoryDomainException(
                        InventoryErrorCode.RESERVATION_NOT_FOUND,
                        "Operation not found: " + query.operationId()));
    enforceObjectAuthorization(query, live);
    return new GetReservationOperationResult(toView(live, false));
  }

  private void enforceObjectAuthorization(
      GetReservationOperationQuery query, ReservationSnapshot reservation) {
    AuthenticatedCaller caller =
        query.caller() != null
            ? query.caller()
            : (callerContext != null ? callerContext.currentCaller().orElse(null) : null);
    if (caller == null || caller.hasPrivilegedAccess()) {
      return;
    }
    if (!caller.userId().equals(reservation.customerId())) {
      throw new InventoryDomainException(
          InventoryErrorCode.UNAUTHORIZED_OR_INELIGIBLE,
          "Caller is not authorized to inspect another customer's reservation operation");
    }
  }

  private static OperationStatusView toView(ReservationSnapshot r, boolean durable) {
    var lineViews =
        r.lines().stream()
            .map(
                l ->
                    new ReservationLineView(
                        l.offerId(),
                        l.categoryId(),
                        l.quantity(),
                        l.unitPriceMinorUnits(),
                        l.currency(),
                        l.sourceType().name()))
            .toList();
    return new OperationStatusView(
        r.operationId(),
        r.reservationId(),
        r.customerId(),
        r.performanceId(),
        r.laneId(),
        r.epoch(),
        r.sequence(),
        r.status().name(),
        durable,
        r.acceptedAt(),
        r.checkoutDeadline(),
        lineViews);
  }
}
