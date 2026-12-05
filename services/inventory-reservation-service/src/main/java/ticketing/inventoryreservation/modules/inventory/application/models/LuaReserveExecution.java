package ticketing.inventoryreservation.modules.inventory.application.models;

import java.util.Objects;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

public record LuaReserveExecution(
    boolean replayed,
    boolean alreadyAcked,
    long epoch,
    long sequence,
    ReservationSnapshot reservation) {
  public LuaReserveExecution {
    Objects.requireNonNull(reservation, "reservation required");
    if (epoch < 1 || sequence < 1) {
      throw new IllegalArgumentException("epoch and sequence must be >= 1");
    }
  }
}
