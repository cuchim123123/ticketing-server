package ticketing.admission.modules.waitingroom.presentation.http.getmyqueuestatus;

import java.time.Instant;
import java.util.UUID;

public record GetMyQueueStatusResponse(
    UUID entryId,
    UUID campaignId,
    String status,
    Long assignedRank,
    long estimatedAhead,
    int recommendedPollSeconds,
    UUID grantId,
    Instant grantExpiresAt,
    UUID boundPerformanceId,
    Integer boundLaneId,
    Long bindingGeneration,
    String bindingStatus,
    String signedBindingEvidence) {}
