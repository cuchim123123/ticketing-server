package ticketing.inventoryreservation.modules.inventory.application.queries.getreservationoperation;

import ticketing.inventoryreservation.modules.inventory.application.models.AuthenticatedCaller;

public record GetReservationOperationQuery(String operationId, AuthenticatedCaller caller) {
  public GetReservationOperationQuery(String operationId) {
    this(operationId, null);
  }

  public GetReservationOperationQuery {
    if (operationId == null || operationId.isBlank()) {
      throw new IllegalArgumentException("operationId required");
    }
  }
}
