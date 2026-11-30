package ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.EscrowTransfer;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.TransferStatus;

/**
 * ADR-02 Cross-Lane Escrow Transfer Coordinator: REQUESTED -> SOURCE_DEBITED -> IN_TRANSIT ->
 * DESTINATION_CREDITED -> COMPLETED. Never credits destination without durable source debit proof;
 * idempotent on replay by transferId.
 */
public final class ExecuteEscrowTransferHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final FifoHandoffQueuePort fifoQueue;
  private final InventoryJournalStorePort journalStore;
  private final Clock clock;

  public ExecuteEscrowTransferHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.fifoQueue = Objects.requireNonNull(fifoQueue, "fifoQueue required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ExecuteEscrowTransferResult handle(ExecuteEscrowTransferCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    EscrowTransfer transfer =
        journalStore
            .findTransfer(command.transferId())
            .orElseGet(
                () -> {
                  EscrowTransfer init =
                      new EscrowTransfer(
                          command.transferId(),
                          command.performanceId(),
                          command.sourceLaneId(),
                          command.destinationLaneId(),
                          command.categoryId(),
                          command.offerId(),
                          command.sourceType(),
                          command.quantity(),
                          command.quotaQuantity(),
                          TransferStatus.REQUESTED,
                          null,
                          null,
                          null,
                          null,
                          now);
                  journalStore.saveTransfer(init);
                  return init;
                });

    if (transfer.status() == TransferStatus.COMPLETED) {
      return toResult(transfer);
    }

    LaneKey srcKey = new LaneKey(command.performanceId(), command.sourceLaneId());
    LaneKey dstKey = new LaneKey(command.performanceId(), command.destinationLaneId());

    // Step 1: Source debit (G/D -> T in-transit) + durable handoff proof BEFORE crediting dest
    if (transfer.status() == TransferStatus.REQUESTED) {
      final EscrowTransfer currentTransfer = transfer;
      transfer =
          laneEngine.executeSerialized(
              srcKey,
              () -> {
                LaneLease srcLease = requireActiveLease(srcKey, now);
                Optional<MutationBatch> debitBatch =
                    laneEngine.executeTransferSourceDebit(
                        srcKey,
                        srcLease.epoch(),
                        srcLease.ownerInstanceId(),
                        command.transferId(),
                        command.categoryId(),
                        command.offerId(),
                        command.sourceType(),
                        command.quantity(),
                        command.quotaQuantity(),
                        now);
                if (debitBatch.isPresent()) {
                  boolean ack = fifoQueue.sendMutationBatch(debitBatch.get(), clock.instant());
                  if (!ack) {
                    return currentTransfer;
                  }
                  laneEngine.markDurableAck(srcKey, srcLease.epoch(), debitBatch.get().toSeq());
                  EscrowTransfer updated =
                      new EscrowTransfer(
                          currentTransfer.transferId(),
                          currentTransfer.performanceId(),
                          currentTransfer.sourceLaneId(),
                          currentTransfer.destinationLaneId(),
                          currentTransfer.categoryId(),
                          currentTransfer.offerId(),
                          currentTransfer.sourceType(),
                          currentTransfer.quantity(),
                          currentTransfer.quotaQuantity(),
                          TransferStatus.SOURCE_DEBITED,
                          srcLease.epoch(),
                          debitBatch.get().toSeq(),
                          null,
                          null,
                          clock.instant());
                  journalStore.saveTransfer(updated);
                  return updated;
                }
                return currentTransfer;
              });
      if (transfer.status() == TransferStatus.REQUESTED) {
        return toResult(transfer);
      }
    }

    if (transfer.status() == TransferStatus.SOURCE_DEBITED) {
      transfer =
          new EscrowTransfer(
              transfer.transferId(),
              transfer.performanceId(),
              transfer.sourceLaneId(),
              transfer.destinationLaneId(),
              transfer.categoryId(),
              transfer.offerId(),
              transfer.sourceType(),
              transfer.quantity(),
              transfer.quotaQuantity(),
              TransferStatus.IN_TRANSIT,
              transfer.sourceDebitEpoch(),
              transfer.sourceDebitSeq(),
              null,
              null,
              clock.instant());
      journalStore.saveTransfer(transfer);
    }

    // Step 2: Destination credit ONLY with durable sourceDebitProof
    if (transfer.status() == TransferStatus.IN_TRANSIT) {
      if (transfer.sourceDebitEpoch() == null || transfer.sourceDebitSeq() == null) {
        throw new InventoryDomainException(
            InventoryErrorCode.MISSING_SOURCE_DEBIT_PROOF,
            "Cannot credit destination without durable source debit proof");
      }
      final EscrowTransfer currentTransfer = transfer;
      String proof =
          currentTransfer.transferId()
              + ":"
              + currentTransfer.sourceDebitEpoch()
              + ":"
              + currentTransfer.sourceDebitSeq();
      transfer =
          laneEngine.executeSerialized(
              dstKey,
              () -> {
                LaneLease dstLease = requireActiveLease(dstKey, clock.instant());
                Optional<MutationBatch> creditBatch =
                    laneEngine.executeTransferDestinationCredit(
                        dstKey,
                        dstLease.epoch(),
                        dstLease.ownerInstanceId(),
                        command.transferId(),
                        proof,
                        command.categoryId(),
                        command.offerId(),
                        command.sourceType(),
                        command.quantity(),
                        command.quotaQuantity(),
                        clock.instant());
                if (creditBatch.isPresent()) {
                  boolean ack = fifoQueue.sendMutationBatch(creditBatch.get(), clock.instant());
                  if (!ack) {
                    return currentTransfer;
                  }
                  laneEngine.markDurableAck(dstKey, dstLease.epoch(), creditBatch.get().toSeq());
                  EscrowTransfer updated =
                      new EscrowTransfer(
                          currentTransfer.transferId(),
                          currentTransfer.performanceId(),
                          currentTransfer.sourceLaneId(),
                          currentTransfer.destinationLaneId(),
                          currentTransfer.categoryId(),
                          currentTransfer.offerId(),
                          currentTransfer.sourceType(),
                          currentTransfer.quantity(),
                          currentTransfer.quotaQuantity(),
                          TransferStatus.DESTINATION_CREDITED,
                          currentTransfer.sourceDebitEpoch(),
                          currentTransfer.sourceDebitSeq(),
                          dstLease.epoch(),
                          creditBatch.get().toSeq(),
                          clock.instant());
                  journalStore.saveTransfer(updated);
                  return updated;
                }
                return currentTransfer;
              });
      if (transfer.status() == TransferStatus.IN_TRANSIT) {
        return toResult(transfer);
      }
    }

    if (transfer.status() == TransferStatus.DESTINATION_CREDITED) {
      laneEngine.completeTransferSourceInTransit(
          srcKey, transfer.transferId(), transfer.categoryId(), transfer.quantity());
      transfer =
          new EscrowTransfer(
              transfer.transferId(),
              transfer.performanceId(),
              transfer.sourceLaneId(),
              transfer.destinationLaneId(),
              transfer.categoryId(),
              transfer.offerId(),
              transfer.sourceType(),
              transfer.quantity(),
              transfer.quotaQuantity(),
              TransferStatus.COMPLETED,
              transfer.sourceDebitEpoch(),
              transfer.sourceDebitSeq(),
              transfer.destCreditEpoch(),
              transfer.destCreditSeq(),
              clock.instant());
      journalStore.saveTransfer(transfer);
    }
    return toResult(transfer);
  }

  private LaneLease requireActiveLease(LaneKey key, Instant now) {
    return journalStore
        .findLease(key)
        .filter(l -> l.isValidAt(now))
        .orElseThrow(
            () ->
                new InventoryDomainException(
                    InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
                    "Active lease unavailable on lane " + key.fifoGroupId()));
  }

  private static ExecuteEscrowTransferResult toResult(EscrowTransfer t) {
    return new ExecuteEscrowTransferResult(
        t.transferId(),
        t.status(),
        t.sourceDebitEpoch(),
        t.sourceDebitSeq(),
        t.destCreditEpoch(),
        t.destCreditSeq());
  }
}
