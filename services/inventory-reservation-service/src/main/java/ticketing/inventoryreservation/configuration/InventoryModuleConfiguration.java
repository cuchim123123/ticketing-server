package ticketing.inventoryreservation.configuration;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneStateReconstructorPort;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.queries.getreservationoperation.GetReservationOperationHandler;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.LeaseOwnershipCoordinator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.publisher.OrderedLaneMutationPublisher;

/** Application-layer wiring for ownership, ordered publisher telemetry, and use-case handlers. */
@Configuration
public class InventoryModuleConfiguration {
  @Bean
  LaneOwnershipPort laneOwnershipCoordinator(
      InventoryJournalStorePort journalStore,
      InventoryInfrastructureProperties props,
      String processIncarnationToken) {
    return new LeaseOwnershipCoordinator(
        journalStore, props.effectiveInstanceId(processIncarnationToken));
  }

  @Bean
  OrderedLaneMutationPublisher orderedLaneMutationPublisher(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      LaneOwnershipPort ownership,
      HashPort hashPort,
      Clock clock,
      MeterRegistry meterRegistry) {
    OrderedLaneMutationPublisher publisher =
        new OrderedLaneMutationPublisher(laneEngine, fifoQueue, ownership, hashPort, clock);
    Gauge.builder(
            "ticketing_inventory_publisher_avg_batch_size",
            publisher,
            OrderedLaneMutationPublisher::averageBatchSize)
        .register(meterRegistry);
    Gauge.builder(
            "ticketing_inventory_publisher_batches_total",
            publisher,
            OrderedLaneMutationPublisher::totalBatchesPublished)
        .register(meterRegistry);
    Gauge.builder(
            "ticketing_inventory_publisher_failures_total",
            publisher,
            OrderedLaneMutationPublisher::totalPublishFailures)
        .register(meterRegistry);
    return publisher;
  }

  @Bean
  InitializeInventoryHandler initializeInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      InventoryInfrastructureProperties props,
      Clock clock) {
    return new InitializeInventoryHandler(
        laneEngine, publisher, ownership, props.effectiveLeaseSeconds(), clock);
  }

  @Bean
  ConfigurePolicyHandler configurePolicyHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      Clock clock) {
    return new ConfigurePolicyHandler(laneEngine, publisher, ownership, clock);
  }

  @Bean
  ReserveInventoryHandler reserveInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      HashPort hashPort,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    return new ReserveInventoryHandler(
        laneEngine, publisher, ownership, hashPort, idGenerator, clock);
  }

  @Bean
  CommitReservationHandler commitReservationHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      Clock clock) {
    return new CommitReservationHandler(laneEngine, publisher, ownership, clock);
  }

  @Bean
  ReleaseReservationHandler releaseReservationHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      Clock clock) {
    return new ReleaseReservationHandler(laneEngine, publisher, ownership, clock);
  }

  @Bean
  FinalizeGuardHandler finalizeGuardHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      Clock clock) {
    return new FinalizeGuardHandler(laneEngine, publisher, ownership, clock);
  }

  @Bean
  RestoreOrRetireHandler restoreOrRetireHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      Clock clock) {
    return new RestoreOrRetireHandler(laneEngine, publisher, ownership, clock);
  }

  @Bean
  ExecuteEscrowTransferHandler executeEscrowTransferHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new ExecuteEscrowTransferHandler(laneEngine, publisher, ownership, journalStore, clock);
  }

  @Bean
  ManageGrantBindingHandler manageGrantBindingHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      Clock clock) {
    return new ManageGrantBindingHandler(laneEngine, publisher, ownership, clock);
  }

  @Bean
  ProcessHandoffHandler processHandoffHandler(
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      LaneStateReconstructorPort reconstructor,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    return new ProcessHandoffHandler(fifoQueue, journalStore, reconstructor, idGenerator, clock);
  }

  @Bean
  RecoverLaneHandler recoverLaneHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      ProcessHandoffHandler processHandoffHandler,
      LaneStateReconstructorPort reconstructor,
      DurableMutationPublisherPort publisher,
      InventoryIdGenerator idGenerator,
      LaneOwnershipPort ownership,
      Clock clock) {
    return new RecoverLaneHandler(
        laneEngine,
        fifoQueue,
        journalStore,
        processHandoffHandler,
        reconstructor,
        publisher,
        idGenerator,
        ownership.clockSkewMargin(),
        clock);
  }

  @Bean
  GetReservationOperationHandler getReservationOperationHandler(
      InventoryJournalStorePort journalStore, InventoryLaneEnginePort laneEngine) {
    return new GetReservationOperationHandler(journalStore, laneEngine);
  }

  @Bean
  GetPerformanceInventoryHandler getPerformanceInventoryHandler(
      InventoryLaneEnginePort laneEngine, InventoryJournalStorePort journalStore, Clock clock) {
    return new GetPerformanceInventoryHandler(laneEngine, journalStore, clock);
  }
}
