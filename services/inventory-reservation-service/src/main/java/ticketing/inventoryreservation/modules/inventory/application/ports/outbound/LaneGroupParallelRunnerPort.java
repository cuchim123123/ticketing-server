package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.util.List;
import java.util.function.Supplier;

/**
 * Runs independent per-lane-group tasks concurrently while preserving FIFO order inside a group.
 */
public interface LaneGroupParallelRunnerPort {
  <T> List<T> runAll(List<Supplier<T>> tasks);
}
