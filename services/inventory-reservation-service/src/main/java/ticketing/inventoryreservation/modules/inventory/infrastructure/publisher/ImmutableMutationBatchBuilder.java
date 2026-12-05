package ticketing.inventoryreservation.modules.inventory.infrastructure.publisher;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxPublishRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.MutationChainVerifier;

/**
 * Constructs bounded, contiguous, immutable {@link MutationBatch} payloads with deterministic
 * {@code batchId} identities so retries preserve exact SQS FIFO deduplication safety.
 */
final class ImmutableMutationBatchBuilder {
  private final MutationChainVerifier chainVerifier;
  private final int maxBatchBytes;

  ImmutableMutationBatchBuilder(MutationChainVerifier chainVerifier, int maxBatchBytes) {
    this.chainVerifier = Objects.requireNonNull(chainVerifier, "chainVerifier required");
    this.maxBatchBytes = Math.max(4_096, maxBatchBytes);
  }

  MutationBatch buildContiguousBatch(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      long expectedFromSeq,
      List<OutboxPublishRecord> candidates) {
    List<MutationRecord> records = new ArrayList<>(candidates.size());
    long expectedSeq = expectedFromSeq;
    int approxBytes = 512;
    for (OutboxPublishRecord candidate : candidates) {
      if (candidate.epoch() != epoch
          || candidate.sequence() != expectedSeq
          || !candidate.ownerInstanceId().equals(ownerInstanceId)) {
        break;
      }
      MutationRecord rec = candidate.record();
      int recBytes = 256 + (rec.detailJson() == null ? 0 : rec.detailJson().length() * 2);
      if (!records.isEmpty() && approxBytes + recBytes > maxBatchBytes) {
        break;
      }
      records.add(rec);
      approxBytes += recBytes;
      expectedSeq++;
    }
    if (records.isEmpty()) {
      return null;
    }

    MutationRecord first = records.getFirst();
    MutationRecord last = records.getLast();
    String batchIdentitySeed =
        "batch:"
            + laneKey.fifoGroupId()
            + ":e"
            + epoch
            + ":s"
            + first.sequence()
            + "-"
            + last.sequence();
    UUID deterministicBatchId =
        UUID.nameUUIDFromBytes(batchIdentitySeed.getBytes(StandardCharsets.UTF_8));
    String payloadHash = chainVerifier.computeBatchPayloadHash(records);
    return new MutationBatch(
        laneKey,
        epoch,
        ownerInstanceId,
        deterministicBatchId,
        first.sequence(),
        last.sequence(),
        first.priorHash(),
        last.endHash(),
        payloadHash,
        records);
  }
}
