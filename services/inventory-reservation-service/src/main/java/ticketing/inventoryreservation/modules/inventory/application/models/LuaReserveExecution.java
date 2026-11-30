package ticketing.inventoryreservation.modules.inventory.application.models;

import java.util.Optional;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

public record LuaReserveExecution(
    boolean replayed, ReservationSnapshot reservation, Optional<MutationBatch> frozenBatch) {
  public LuaReserveExecution {
    frozenBatch = frozenBatch == null ? Optional.empty() : frozenBatch;
  }
}
