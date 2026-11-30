package ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer;

import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.TransferStatus;

public record ExecuteEscrowTransferResult(
    UUID transferId,
    TransferStatus status,
    Long sourceDebitEpoch,
    Long sourceDebitSeq,
    Long destCreditEpoch,
    Long destCreditSeq) {}
