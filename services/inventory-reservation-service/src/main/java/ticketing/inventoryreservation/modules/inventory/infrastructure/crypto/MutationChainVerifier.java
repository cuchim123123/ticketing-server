package ticketing.inventoryreservation.modules.inventory.infrastructure.crypto;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;

/**
 * Single authoritative cryptographic hash-chain & payload-hash verifier shared across ordered
 * publishing, DynamoDB transactional journal application, and deterministic lane recovery.
 */
public final class MutationChainVerifier {
  private final HashPort hashPort;

  public MutationChainVerifier(HashPort hashPort) {
    this.hashPort = Objects.requireNonNull(hashPort, "hashPort required");
  }

  public boolean isBatchIntegrityValid(MutationBatch batch) {
    Objects.requireNonNull(batch, "batch required");
    long expectedSeq = batch.fromSeq();
    String expectedPrior = batch.priorHash();
    StringBuilder payloadSeed = new StringBuilder();
    for (MutationRecord rec : batch.records()) {
      if (rec.epoch() != batch.epoch()
          || rec.sequence() != expectedSeq
          || !expectedPrior.equals(rec.priorHash())) {
        return false;
      }
      String recomputed =
          hashPort.chainHashHex(
              rec.priorHash() + "|" + rec.epoch() + "|" + rec.sequence() + "|" + rec.payloadHash());
      if (!recomputed.equals(rec.endHash())) {
        return false;
      }
      appendRecordSeed(payloadSeed, rec);
      expectedPrior = rec.endHash();
      expectedSeq++;
    }
    if (expectedSeq - 1L != batch.toSeq() || !expectedPrior.equals(batch.endHash())) {
      return false;
    }
    return hashPort.sha256Hex(payloadSeed.toString()).equals(batch.payloadHash());
  }

  public void assertBatchIntegrityValid(MutationBatch batch) {
    if (!isBatchIntegrityValid(batch)) {
      throw new InventoryDomainException(
          InventoryErrorCode.CONSERVATION_VIOLATION,
          "Corrupt mutation batch hash chain or payloadHash for batch " + batch.batchId());
    }
  }

  public String computeBatchPayloadHash(List<MutationRecord> records) {
    StringBuilder payloadSeed = new StringBuilder();
    for (MutationRecord rec : records) {
      appendRecordSeed(payloadSeed, rec);
    }
    return hashPort.sha256Hex(payloadSeed.toString());
  }

  /**
   * Verifies that every overlapping record ({@code seq <= lastAppliedSeq}) matches the already
   * committed journal byte-for-byte, then returns the contiguous uncommitted suffix batch {@code
   * (lastAppliedSeq + 1)..toSeq}, or {@code null} on any payload/hash mismatch.
   */
  public MutationBatch extractVerifiedUncommittedSuffix(
      MutationBatch incoming,
      Map<Long, MutationRecord> committedBySeq,
      long lastAppliedSeq,
      String lastAppliedHash) {
    List<MutationRecord> suffix = new ArrayList<>();
    for (MutationRecord rec : incoming.records()) {
      if (rec.sequence() <= lastAppliedSeq) {
        MutationRecord stored = committedBySeq.get(rec.sequence());
        if (stored == null
            || !stored.payloadHash().equals(rec.payloadHash())
            || !stored.endHash().equals(rec.endHash())
            || !stored.priorHash().equals(rec.priorHash())
            || stored.mutationType() != rec.mutationType()) {
          return null;
        }
      } else {
        suffix.add(rec);
      }
    }
    if (suffix.isEmpty()) {
      return null;
    }
    MutationRecord first = suffix.getFirst();
    MutationRecord last = suffix.getLast();
    if (first.sequence() != lastAppliedSeq + 1L || !lastAppliedHash.equals(first.priorHash())) {
      return null;
    }
    String seed =
        "batch:"
            + incoming.laneKey().fifoGroupId()
            + ":e"
            + incoming.epoch()
            + ":s"
            + first.sequence()
            + "-"
            + last.sequence();
    return new MutationBatch(
        incoming.laneKey(),
        incoming.epoch(),
        incoming.ownerInstanceId(),
        UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8)),
        first.sequence(),
        last.sequence(),
        first.priorHash(),
        last.endHash(),
        computeBatchPayloadHash(suffix),
        List.copyOf(suffix));
  }

  private static void appendRecordSeed(StringBuilder seed, MutationRecord rec) {
    seed.append(rec.sequence())
        .append(':')
        .append(rec.payloadHash())
        .append(':')
        .append(rec.endHash())
        .append('|');
  }
}
