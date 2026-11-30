package ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import ticketing.inventoryreservation.modules.inventory.application.models.HandoffEnvelope;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;

/**
 * ADR-01 Async Inventory Persistence Worker: Consumes ordered MUTATION_BATCH and SEAL envelopes
 * from inventory.persistence.fifo, enforces contiguous sequence and hash chaining into DynamoDB
 * journal/reservations/outbox, and durably stages any poison/corrupted/post-seal messages in
 * DynamoDB BEFORE deletion (NO automatic DLQ removal).
 */
public final class ProcessHandoffHandler {
  private final FifoHandoffQueuePort fifoQueue;
  private final InventoryJournalStorePort journalStore;
  private final InventoryLaneEnginePort laneEngine;
  private final InventoryIdGenerator idGenerator;
  private final Clock clock;

  public ProcessHandoffHandler(
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      InventoryLaneEnginePort laneEngine,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    this.fifoQueue = Objects.requireNonNull(fifoQueue, "fifoQueue required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ProcessHandoffResult handle(ProcessHandoffCommand command) {
    Objects.requireNonNull(command, "command required");
    List<HandoffEnvelope> envelopes = fifoQueue.receive(command.maxMessages());
    int applied = 0;
    int duplicates = 0;
    int seals = 0;
    int poison = 0;

    for (HandoffEnvelope env : envelopes) {
      Instant now = clock.instant();
      if (env.isSeal()) {
        journalStore.applySeal(env.sealMarker(), now);
        fifoQueue.deleteMessage(env.receiptHandle());
        seals++;
        continue;
      }
      MutationBatch batch = env.mutationBatch();
      LaneStateSnapshot snapshot = laneEngine.snapshotLaneCompact(batch.laneKey()).orElse(null);
      String status = journalStore.applyOrderedBatch(batch, snapshot, now);
      switch (status) {
        case "APPLIED" -> {
          fifoQueue.deleteMessage(env.receiptHandle());
          applied++;
        }
        case "DUPLICATE" -> {
          fifoQueue.deleteMessage(env.receiptHandle());
          duplicates++;
        }
        case "STALE_POST_SEAL_REJECTED" -> {
          journalStore.stagePoisonMessage(
              new PoisonRecord(
                  idGenerator.nextId().toString(),
                  batch.laneKey(),
                  batch.epoch(),
                  env.messageId(),
                  "STALE_POST_SEAL_OLD_EPOCH_BATCH",
                  now));
          fifoQueue.deleteMessage(env.receiptHandle());
          poison++;
        }
        case "HASH_MISMATCH", "GAP_DETECTED" -> {
          journalStore.stagePoisonMessage(
              new PoisonRecord(
                  idGenerator.nextId().toString(),
                  batch.laneKey(),
                  batch.epoch(),
                  env.messageId(),
                  status + ":from=" + batch.fromSeq() + ":to=" + batch.toSeq(),
                  now));
          if ("HASH_MISMATCH".equals(status)) {
            journalStore
                .findLease(batch.laneKey())
                .ifPresent(
                    l ->
                        journalStore.transitionLaneState(
                            batch.laneKey(),
                            l.epoch(),
                            l.state(),
                            LaneLifecycleState.QUARANTINED,
                            now));
          }
          fifoQueue.deleteMessage(env.receiptHandle());
          poison++;
        }
        default -> {
          journalStore.stagePoisonMessage(
              new PoisonRecord(
                  idGenerator.nextId().toString(),
                  batch.laneKey(),
                  batch.epoch(),
                  env.messageId(),
                  "UNKNOWN_PERSISTENCE_STATUS:" + status,
                  now));
          fifoQueue.deleteMessage(env.receiptHandle());
          poison++;
        }
      }
    }
    return new ProcessHandoffResult(applied, duplicates, seals, poison);
  }
}
