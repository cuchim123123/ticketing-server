package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** ADR-01 immutable ordered MUTATION_BATCH transmitted in a single SQS FIFO SendMessage. */
public record MutationBatch(
    LaneKey laneKey,
    long epoch,
    String ownerInstanceId,
    UUID batchId,
    long fromSeq,
    long toSeq,
    String priorHash,
    String endHash,
    String payloadHash,
    List<MutationRecord> records) {
  public MutationBatch {
    Objects.requireNonNull(laneKey, "laneKey required");
    Objects.requireNonNull(ownerInstanceId, "ownerInstanceId required");
    Objects.requireNonNull(batchId, "batchId required");
    Objects.requireNonNull(priorHash, "priorHash required");
    Objects.requireNonNull(endHash, "endHash required");
    Objects.requireNonNull(payloadHash, "payloadHash required");
    records = List.copyOf(Objects.requireNonNull(records, "records required"));
    if (records.isEmpty() || fromSeq < 1 || toSeq < fromSeq) {
      throw new IllegalArgumentException("MutationBatch must contain contiguous records");
    }
    if (records.getFirst().sequence() != fromSeq || records.getLast().sequence() != toSeq) {
      throw new IllegalArgumentException("Batch sequence bounds must match first and last records");
    }
  }
}
