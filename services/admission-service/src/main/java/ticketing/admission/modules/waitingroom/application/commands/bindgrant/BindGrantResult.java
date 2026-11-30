package ticketing.admission.modules.waitingroom.application.commands.bindgrant;

import java.time.Instant;
import java.util.UUID;

public record BindGrantResult(
    UUID bindingId,
    UUID grantId,
    UUID performanceId,
    int laneId,
    long bindingGeneration,
    String status,
    String signedEvidence,
    Instant expiresAt) {}
