package ticketing.admission.modules.waitingroom.infrastructure.gateway;

import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import ticketing.admission.modules.waitingroom.application.ports.outbound.InventoryBindingGatewayPort;
import ticketing.admission.modules.waitingroom.domain.valueobjects.CapacitySignals;

/** Local standalone Inventory binding adapter recording installed/revoked/consumed binding keys. */
public final class LocalInventoryBindingGateway implements InventoryBindingGatewayPort {
  private final Map<String, String> stateByKey = new ConcurrentHashMap<>();
  private volatile CapacitySignals stubSignals;

  public void setStubSignals(CapacitySignals signals) {
    this.stubSignals = signals;
  }

  public Map<String, String> stateSnapshot() {
    return Map.copyOf(stateByKey);
  }

  public void markConsumedExternally(String bindingKey) {
    stateByKey.put(bindingKey, "CONSUMED");
  }

  public void markUnknownExternally(String bindingKey) {
    stateByKey.put(bindingKey, "UNKNOWN");
  }

  @Override
  public boolean installBinding(
      UUID performanceId, int laneId, String bindingKey, String operationId) {
    stateByKey.putIfAbsent(bindingKey, "ACTIVE");
    return true;
  }

  @Override
  public String revokeBinding(
      UUID performanceId, int laneId, String bindingKey, String operationId) {
    String cur = stateByKey.get(bindingKey);
    if ("CONSUMED".equals(cur)) {
      return "ALREADY_CONSUMED";
    }
    if ("UNKNOWN".equals(cur)) {
      return "UNKNOWN";
    }
    stateByKey.put(bindingKey, "REVOKED");
    return "UNUSED_REVOKED";
  }

  @Override
  public Optional<CapacitySignals> fetchCapacitySignals(
      Collection<UUID> performanceIds, int activeUnusedGrants) {
    if (stubSignals != null) {
      return Optional.of(stubSignals);
    }
    return Optional.of(
        new CapacitySignals(Instant.now(), 20L, 0L, 1_000, Math.max(0, activeUnusedGrants), false));
  }
}
