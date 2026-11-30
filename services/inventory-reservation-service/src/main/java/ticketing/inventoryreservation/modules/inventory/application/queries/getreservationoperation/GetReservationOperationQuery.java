package ticketing.inventoryreservation.modules.inventory.application.queries.getreservationoperation;

public record GetReservationOperationQuery(String operationId) {
  public GetReservationOperationQuery {
    if (operationId == null || operationId.isBlank()) {
      throw new IllegalArgumentException("operationId required");
    }
  }
}
