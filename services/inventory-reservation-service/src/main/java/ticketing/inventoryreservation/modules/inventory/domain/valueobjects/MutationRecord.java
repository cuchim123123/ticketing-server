package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record MutationRecord(
    long epoch,
    long sequence,
    String operationId,
    MutationType mutationType,
    String payloadHash,
    String priorHash,
    String endHash,
    Instant logicalTime,
    UUID reservationId,
    String detailJson) {
  public MutationRecord {
    if (epoch < 1 || sequence < 1) {
      throw new IllegalArgumentException("epoch and sequence must be >= 1");
    }
    Objects.requireNonNull(operationId, "operationId required");
    Objects.requireNonNull(mutationType, "mutationType required");
    Objects.requireNonNull(payloadHash, "payloadHash required");
    Objects.requireNonNull(priorHash, "priorHash required");
    Objects.requireNonNull(endHash, "endHash required");
    Objects.requireNonNull(logicalTime, "logicalTime required");
    detailJson = detailJson == null ? "{}" : detailJson;
  }
}
