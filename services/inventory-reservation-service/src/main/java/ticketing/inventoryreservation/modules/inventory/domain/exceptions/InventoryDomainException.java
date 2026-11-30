package ticketing.inventoryreservation.modules.inventory.domain.exceptions;

import java.util.Objects;

public final class InventoryDomainException extends RuntimeException {
  private static final long serialVersionUID = 1L;
  private final InventoryErrorCode code;

  public InventoryDomainException(InventoryErrorCode code, String message) {
    super(message);
    this.code = Objects.requireNonNull(code, "code required");
  }

  public InventoryErrorCode code() {
    return code;
  }
}
