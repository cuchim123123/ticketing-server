package ticketing.admission.modules.waitingroom.presentation.http.bindgrant;

import java.time.Instant;
import java.util.UUID;

public record BindGrantResponse(
    UUID bindingId,
    UUID grantId,
    UUID performanceId,
    int laneId,
    long bindingGeneration,
    String status,
    String signedEvidence,
    Instant expiresAt) {}
