package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;

final class InventoryPass3FailClosedCommandTest {
  private static final Instant NOW = Instant.parse("2027-01-10T10:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

  @Test
  void aud15FailsClosedWhenReleaseOmitsStillSellableOrRestoreOmitsEligibleForResale() {
    UUID perfId = UUID.randomUUID();
    UUID resId = UUID.randomUUID();
    ReleaseReservationHandler releaseHandler = mock(ReleaseReservationHandler.class);
    RestoreOrRetireHandler restoreHandler = mock(RestoreOrRetireHandler.class);
    InventoryLaneEnginePort laneEngine = mock(InventoryLaneEnginePort.class);
    InventoryJournalStorePort journalStore = mock(InventoryJournalStorePort.class);
    LaneOwnershipPort ownership = mock(LaneOwnershipPort.class);
    SqsQueueEnvelopeSupport sqsSupport = mock(SqsQueueEnvelopeSupport.class);

    when(journalStore.isCommandGroupQuarantined(anyString())).thenReturn(false);

    Message badRelease =
        Message.builder()
            .messageId("m-rel")
            .receiptHandle("rh-rel")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "res:" + resId))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"ReleaseReservation\",\"payload\":{\"performanceId\":\""
                    + perfId
                    + "\",\"reservationId\":\""
                    + resId
                    + "\",\"laneId\":0,\"reason\":\"EXPIRED\"}}")
            .build();
    Message badRestore =
        Message.builder()
            .messageId("m-rest")
            .receiptHandle("rh-rest")
            .attributes(
                Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "res:" + UUID.randomUUID()))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"RestoreOrRetireInventory\",\"payload\":{\"performanceId\":\""
                    + perfId
                    + "\",\"reservationId\":\""
                    + resId
                    + "\",\"laneId\":0,\"reason\":\"USER_CANCEL\"}}")
            .build();
    when(sqsSupport.receiveMessages("inventory-commands.fifo", 10, 1))
        .thenReturn(List.of(badRelease, badRestore));

    InventoryCommandDispatcherWorker worker =
        new InventoryCommandDispatcherWorker(
            mock(InitializeInventoryHandler.class),
            mock(ConfigurePolicyHandler.class),
            mock(CommitReservationHandler.class),
            mock(FinalizeGuardHandler.class),
            releaseHandler,
            restoreHandler,
            mock(ExecuteEscrowTransferHandler.class),
            mock(RecoverLaneHandler.class),
            laneEngine,
            journalStore,
            ownership,
            sqsSupport,
            new ObjectMapper(),
            FIXED_CLOCK,
            "inventory-commands.fifo",
            "booking-commands.fifo",
            "catalog-replies.fifo",
            "campaign-replies.fifo",
            30,
            () -> {});

    worker.runCommandsStep();

    verify(releaseHandler, never()).execute(any());
    verify(restoreHandler, never()).execute(any());
    verify(journalStore, times(2))
        .quarantineCommandGroup(
            anyString(), anyString(), anyString(), anyString(), anyString(), any());
  }
}
