package ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack;

import java.util.List;
import java.util.UUID;

public record RecordCancellationBarrierAckCommand(
    UUID performanceId,
    String participant,
    UUID messageId,
    UUID operationId,
    int sealedReservationCount,
    List<UUID> sealedReservationIds) {
  public RecordCancellationBarrierAckCommand(
      UUID performanceId,
      String participant,
      UUID messageId,
      UUID operationId,
      int sealedReservationCount) {
    this(performanceId, participant, messageId, operationId, sealedReservationCount, List.of());
  }

  public RecordCancellationBarrierAckCommand {
    sealedReservationIds =
        sealedReservationIds == null ? List.of() : List.copyOf(sealedReservationIds);
  }
}
