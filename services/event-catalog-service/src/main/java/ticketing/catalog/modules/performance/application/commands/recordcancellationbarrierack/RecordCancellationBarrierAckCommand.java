package ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack;

import java.util.UUID;

public record RecordCancellationBarrierAckCommand(
    UUID performanceId,
    String participant,
    UUID messageId,
    UUID operationId,
    int sealedReservationCount) {}
