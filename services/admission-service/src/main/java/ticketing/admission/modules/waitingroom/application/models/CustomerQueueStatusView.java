package ticketing.admission.modules.waitingroom.application.models;

import java.time.Instant;
import java.util.UUID;

public record CustomerQueueStatusView(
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
