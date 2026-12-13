package ticketing.admission.modules.waitingroom.application.ports.outbound;

import java.time.Instant;
import java.util.UUID;

/**
 * Outbound port to Inventory authority for ADR-03 grant binding install & revoke. MUST be invoked
 * OUTSIDE local database transactions.
 */
public interface InventoryBindingGatewayPort {
  boolean installBinding(UUID performanceId, int laneId, String bindingKey, String operationId);

  default boolean installBinding(
      UUID performanceId,
      int laneId,
      String bindingKey,
      String operationId,
      UUID customerId,
      UUID campaignId,
      Instant expiresAt) {
    return installBinding(performanceId, laneId, bindingKey, operationId);
  }

  /**
   * Returns "UNUSED_REVOKED", "ALREADY_CONSUMED", or "UNKNOWN". Rebind is ONLY permitted when
   * "UNUSED_REVOKED" is returned!
   */
  String revokeBinding(UUID performanceId, int laneId, String bindingKey, String operationId);
}
