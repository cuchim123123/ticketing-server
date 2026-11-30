package ticketing.admission.modules.waitingroom.presentation.http.getpublicsnapshot;

import java.time.Instant;
import java.util.UUID;

public record GetPublicSnapshotResponse(
    UUID campaignId,
    String status,
    boolean cohortFrozen,
    long waitingCount,
    long activeGrantsCount,
    long servedPosition,
    Instant salesStartsAt,
    Instant salesEndsAt) {}
