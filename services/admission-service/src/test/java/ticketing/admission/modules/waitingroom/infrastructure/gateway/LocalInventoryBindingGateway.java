package ticketing.admission.modules.waitingroom.infrastructure.gateway;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import ticketing.admission.modules.waitingroom.application.ports.outbound.InventoryBindingGatewayPort;

/** Local standalone Inventory binding adapter recording installed/revoked/consumed binding keys. */
public final class LocalInventoryBindingGateway implements InventoryBindingGatewayPort {
  private final Map<String, String> stateByKey = new ConcurrentHashMap<>();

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
}
