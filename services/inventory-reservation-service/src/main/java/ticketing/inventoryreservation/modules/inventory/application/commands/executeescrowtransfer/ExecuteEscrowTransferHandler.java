package ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import ticketing.inventoryreservation.modules.inventory.application.models.DurablePublishOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.PeerLaneGatewayPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.EscrowTransfer;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.TransferStatus;

/**
 * ADR-02 Cross-Lane Escrow Transfer Coordinator: REQUESTED -> SOURCE_DEBITED -> IN_TRANSIT ->
 * DESTINATION_CREDITED -> COMPLETED. Uses the unified atomic Lua outbox + ordered publisher for all
 * three lane mutations (source debit, destination credit, and source in-transit settlement) so
 * retries after lost SQS ACKs never livelock.
 */
public final class ExecuteEscrowTransferHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final DurableMutationPublisherPort publisher;
  private final LaneOwnershipPort ownership;
  private final InventoryJournalStorePort journalStore;
  private final PeerLaneGatewayPort peerGateway;
  private final Clock clock;

  public ExecuteEscrowTransferHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    this(laneEngine, publisher, ownership, journalStore, null, clock);
  }

  public ExecuteEscrowTransferHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      InventoryJournalStorePort journalStore,
      PeerLaneGatewayPort peerGateway,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.publisher = Objects.requireNonNull(publisher, "publisher required");
    this.ownership = Objects.requireNonNull(ownership, "ownership required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.peerGateway = peerGateway;
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ExecuteEscrowTransferResult execute(ExecuteEscrowTransferCommand command) {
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

    // Step 1: Source debit (G/D -> T) + durable prefix ACK before crediting destination
    if (transfer.status() == TransferStatus.REQUESTED) {
      Optional<String> peerEndpoint = remotePeerEndpoint(srcKey, clock.instant());
      if (peerEndpoint.isPresent()) {
        transfer = delegateStepToPeer(peerEndpoint.get(), command, transfer.status());
      } else {
        LaneLease srcLease = ownership.requireOwnedActiveLease(srcKey, clock.instant());
        publisher.checkBackpressure(srcKey);
        LaneMutationReceipt debitReceipt =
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
                clock.instant());
        if (!debitReceipt.alreadyAcked()) {
          DurablePublishOutcome ack =
              publisher.awaitDurablePrefix(
                  srcKey, srcLease, debitReceipt.sequence(), clock.instant());
          if (!ack.acknowledged()) {
            throw new InventoryDomainException(
                InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
                "Escrow source debit handoff unacknowledged: " + ack.failureReason());
          }
        }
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
                TransferStatus.SOURCE_DEBITED,
                debitReceipt.epoch(),
                debitReceipt.sequence(),
                null,
                null,
                clock.instant());
        journalStore.saveTransfer(transfer);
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

    // Step 2: Destination credit ONLY with durable source debit proof
    if (transfer.status() == TransferStatus.IN_TRANSIT) {
      if (transfer.sourceDebitEpoch() == null || transfer.sourceDebitSeq() == null) {
        throw new InventoryDomainException(
            InventoryErrorCode.MISSING_SOURCE_DEBIT_PROOF,
            "Cannot credit destination without durable source debit proof");
      }
      Optional<String> peerEndpoint = remotePeerEndpoint(dstKey, clock.instant());
      if (peerEndpoint.isPresent()) {
        transfer = delegateStepToPeer(peerEndpoint.get(), command, transfer.status());
      } else {
        String proof =
            transfer.transferId()
                + ":"
                + transfer.sourceDebitEpoch()
                + ":"
                + transfer.sourceDebitSeq();
        LaneLease dstLease = ownership.requireOwnedActiveLease(dstKey, clock.instant());
        publisher.checkBackpressure(dstKey);
        LaneMutationReceipt creditReceipt =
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
        if (!creditReceipt.alreadyAcked()) {
          DurablePublishOutcome ack =
              publisher.awaitDurablePrefix(
                  dstKey, dstLease, creditReceipt.sequence(), clock.instant());
          if (!ack.acknowledged()) {
            throw new InventoryDomainException(
                InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
                "Escrow destination credit handoff unacknowledged: " + ack.failureReason());
          }
        }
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
                TransferStatus.DESTINATION_CREDITED,
                transfer.sourceDebitEpoch(),
                transfer.sourceDebitSeq(),
                creditReceipt.epoch(),
                creditReceipt.sequence(),
                clock.instant());
        journalStore.saveTransfer(transfer);
      }
    }

    // Step 3: Fenced, journaled settlement of source lane in-transit bucket (T -= qty, C -= qty)
    if (transfer.status() == TransferStatus.DESTINATION_CREDITED) {
      Optional<String> peerEndpoint = remotePeerEndpoint(srcKey, clock.instant());
      if (peerEndpoint.isPresent()) {
        transfer = delegateStepToPeer(peerEndpoint.get(), command, transfer.status());
      } else {
        LaneLease srcLease = ownership.requireOwnedActiveLease(srcKey, clock.instant());
        publisher.checkBackpressure(srcKey);
        LaneMutationReceipt completeReceipt =
            laneEngine.executeCompleteTransferInTransit(
                srcKey,
                srcLease.epoch(),
                srcLease.ownerInstanceId(),
                transfer.transferId(),
                transfer.categoryId(),
                transfer.quantity(),
                clock.instant());
        if (!completeReceipt.alreadyAcked()) {
          DurablePublishOutcome ack =
              publisher.awaitDurablePrefix(
                  srcKey, srcLease, completeReceipt.sequence(), clock.instant());
          if (!ack.acknowledged()) {
            throw new InventoryDomainException(
                InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
                "Escrow completion handoff unacknowledged: " + ack.failureReason());
          }
        }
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
    }
    if (transfer.status() != TransferStatus.COMPLETED) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
          "Escrow transfer " + transfer.transferId() + " did not complete: " + transfer.status());
    }
    return toResult(transfer);
  }

  private Optional<String> remotePeerEndpoint(LaneKey laneKey, Instant now) {
    if (peerGateway == null || ownership.hasFreshLocalOwnership(laneKey, now)) {
      return Optional.empty();
    }
    return journalStore
        .findLeaseFresh(laneKey)
        .filter(
            l ->
                l.isValidAt(now)
                    && !ownership.ownerInstanceId().equals(l.ownerInstanceId())
                    && !l.ownerEndpoint().isBlank()
                    && !l.ownerEndpoint().equals(ownership.ownerEndpoint()))
        .map(LaneLease::ownerEndpoint);
  }

  private EscrowTransfer delegateStepToPeer(
      String ownerEndpoint, ExecuteEscrowTransferCommand command, TransferStatus priorStatus) {
    peerGateway.forwardEscrowTransfer(
        ownerEndpoint,
        new PeerLaneGatewayPort.EscrowTransferPayload(
            command.transferId(),
            command.performanceId(),
            command.sourceLaneId(),
            command.destinationLaneId(),
            command.categoryId(),
            command.offerId(),
            command.sourceType(),
            command.quantity(),
            command.quotaQuantity()));
    EscrowTransfer updated =
        journalStore
            .findTransfer(command.transferId())
            .orElseThrow(
                () ->
                    new InventoryDomainException(
                        InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
                        "Escrow transfer missing after peer step: " + command.transferId()));
    if (updated.status() == priorStatus) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Peer did not advance escrow transfer " + command.transferId() + " past " + priorStatus);
    }
    return updated;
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
