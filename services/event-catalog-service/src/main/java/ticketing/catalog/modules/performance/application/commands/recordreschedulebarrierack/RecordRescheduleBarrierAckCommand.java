package ticketing.catalog.modules.performance.application.commands.recordreschedulebarrierack;

import java.util.UUID;

public record RecordRescheduleBarrierAckCommand(
    UUID performanceId, String participant, UUID messageId, UUID operationId) {}
