package ticketing.admission.modules.waitingroom.application.commands.joinqueue;

import java.time.Instant;
import java.util.UUID;

public record JoinQueueResult(
    UUID entryId,
    UUID campaignId,
    String status,
    boolean prequeueMember,
    Long assignedRank,
    boolean existingEntry,
    Instant joinedAt) {}
