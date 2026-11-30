package ticketing.admission.modules.waitingroom.application.models;

import java.time.Instant;
import java.util.UUID;

public record PublicRoomSnapshotView(
    UUID campaignId,
    String status,
    boolean cohortFrozen,
    long waitingCount,
    long activeGrantsCount,
    long servedPosition,
    Instant salesStartsAt,
    Instant salesEndsAt) {}
