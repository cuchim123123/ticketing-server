package ticketing.admission.modules.waitingroom.presentation.http.joinqueue;

import java.time.Instant;
import java.util.UUID;

public record JoinQueueResponse(
    UUID entryId,
    UUID campaignId,
    String status,
    boolean prequeueMember,
    Long assignedRank,
    boolean existingEntry,
    Instant joinedAt) {}
