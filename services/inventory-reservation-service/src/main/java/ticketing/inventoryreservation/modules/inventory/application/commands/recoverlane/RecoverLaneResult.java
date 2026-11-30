package ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane;

import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;

public record RecoverLaneResult(
    UUID performanceId,
    int laneId,
    long oldEpoch,
    long newEpoch,
    long sealedThroughSeq,
    LaneLifecycleState finalState,
    String detail) {}
