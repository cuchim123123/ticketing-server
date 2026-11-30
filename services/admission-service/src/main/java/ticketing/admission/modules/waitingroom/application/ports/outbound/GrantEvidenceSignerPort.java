package ticketing.admission.modules.waitingroom.application.ports.outbound;

import java.time.Instant;
import java.util.UUID;

public interface GrantEvidenceSignerPort {
  String signBindingEvidence(
      UUID grantId,
      UUID campaignId,
      UUID customerId,
      UUID performanceId,
      int laneId,
      long bindingGeneration,
      Instant expiresAt);
}
