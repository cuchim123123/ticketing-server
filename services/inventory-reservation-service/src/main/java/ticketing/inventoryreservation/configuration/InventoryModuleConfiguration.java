package ticketing.inventoryreservation.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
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
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.AuthorizationLeaseVerifierPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.CallerContextPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryMetricsPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneGroupParallelRunnerPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneStateReconstructorPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.PeerLaneGatewayPort;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.queries.getreservationoperation.GetReservationOperationHandler;
import ticketing.inventoryreservation.modules.inventory.infrastructure.metrics.InventoryGaugeRefresher;
import ticketing.inventoryreservation.modules.inventory.infrastructure.metrics.MicrometerInventoryMetricsAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.HttpPeerLaneGateway;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.LeaseOwnershipCoordinator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.publisher.OrderedLaneMutationPublisher;
import ticketing.inventoryreservation.modules.inventory.infrastructure.workers.BoundedLaneGroupParallelRunner;
import ticketing.inventoryreservation.modules.inventory.infrastructure.workers.InventoryRuntimeWorkers;

/** Application-layer wiring for ownership, ordered publisher telemetry, and use-case handlers. */
@Configuration
public class InventoryModuleConfiguration {
  @Bean
  LaneOwnershipPort laneOwnershipCoordinator(
      InventoryJournalStorePort journalStore,
      InventoryInfrastructureProperties props,
      String processIncarnationToken) {
    return new LeaseOwnershipCoordinator(
        journalStore,
        props.effectiveInstanceId(processIncarnationToken),
        props.effectiveAdvertisedUrl());
  }

  @Bean(destroyMethod = "close")
  BoundedLaneGroupParallelRunner laneGroupParallelRunner() {
    return new BoundedLaneGroupParallelRunner(4);
  }

  @Bean
  InventoryMetricsPort inventoryMetricsPort(MeterRegistry meterRegistry) {
    return new MicrometerInventoryMetricsAdapter(meterRegistry);
  }

  @Bean
  InventoryGaugeRefresher inventoryGaugeRefresher(
      InventoryJournalStorePort journalStore, MeterRegistry meterRegistry) {
    InventoryGaugeRefresher refresher = new InventoryGaugeRefresher(journalStore);
    Gauge.builder(
            "ticketing_inventory_lanes_quarantined",
            refresher,
            InventoryGaugeRefresher::lanesQuarantined)
        .register(meterRegistry);
    Gauge.builder(
            "ticketing_inventory_poison_staging_records",
            refresher,
            InventoryGaugeRefresher::poisonStagingRecords)
        .register(meterRegistry);
    Gauge.builder(
            "ticketing_inventory_sequence_gap_count",
            refresher,
            InventoryGaugeRefresher::sequenceGapCount)
        .register(meterRegistry);
    return refresher;
  }

  @Bean
  PeerLaneGatewayPort peerLaneGatewayPort(
      ObjectMapper objectMapper, InventoryInfrastructureProperties props) {
    return new HttpPeerLaneGateway(objectMapper, props.effectiveGrpcInternalAuthToken());
  }

  @Bean
  FilterRegistrationBean<PeerLaneRpcFilter> peerLaneRpcFilterRegistration(
      InventoryInfrastructureProperties props,
      ObjectMapper objectMapper,
      ConfigurePolicyHandler configurePolicyHandler,
      ManageGrantBindingHandler manageGrantBindingHandler,
      ExecuteEscrowTransferHandler executeEscrowTransferHandler,
      ObjectProvider<InventoryRuntimeWorkers> runtimeWorkersProvider) {
    PeerLaneRpcFilter filter =
        new PeerLaneRpcFilter(
            props.effectiveGrpcInternalAuthToken(),
            objectMapper,
            configurePolicyHandler,
            manageGrantBindingHandler,
            executeEscrowTransferHandler,
            rawBody -> {
              InventoryRuntimeWorkers workers = runtimeWorkersProvider.getIfAvailable();
              return workers != null && workers.dispatchPeerCommand(rawBody);
            });
    FilterRegistrationBean<PeerLaneRpcFilter> reg = new FilterRegistrationBean<>(filter);
    reg.setOrder(0);
    return reg;
  }

  @Bean
  OrderedLaneMutationPublisher orderedLaneMutationPublisher(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      LaneOwnershipPort ownership,
      InventoryJournalStorePort journalStore,
      HashPort hashPort,
      InventoryInfrastructureProperties props,
      Clock clock,
      MeterRegistry meterRegistry) {
    OrderedLaneMutationPublisher publisher =
        new OrderedLaneMutationPublisher(
            laneEngine,
            fifoQueue,
            ownership,
            hashPort,
            clock,
            OrderedLaneMutationPublisher.DEFAULT_MAX_BATCH_SIZE,
            OrderedLaneMutationPublisher.DEFAULT_MAX_BATCH_BYTES,
            OrderedLaneMutationPublisher.DEFAULT_MAX_PENDING_PER_LANE,
            props.effectiveMaxJournalLagPerLane(),
            OrderedLaneMutationPublisher.DEFAULT_WAIT_TIMEOUT_MS);
    publisher.attachJournalStore(journalStore);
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
    Gauge.builder(
            "ticketing_inventory_journal_lag_max",
            publisher,
            OrderedLaneMutationPublisher::maxObservedJournalLag)
        .register(meterRegistry);
    Gauge.builder(
            "ticketing_inventory_outbox_pending",
            publisher,
            OrderedLaneMutationPublisher::totalEstimatedPendingOutbox)
        .register(meterRegistry);
    Gauge.builder(
            "ticketing_inventory_pending_handoff_oldest_seconds",
            publisher,
            OrderedLaneMutationPublisher::oldestPendingAgeSeconds)
        .register(meterRegistry);
    return publisher;
  }

  @Bean
  InitializeInventoryHandler initializeInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      InventoryJournalStorePort journalStore,
      InventoryInfrastructureProperties props,
      Clock clock) {
    return new InitializeInventoryHandler(
        laneEngine, publisher, ownership, journalStore, props.effectiveLeaseSeconds(), clock);
  }

  @Bean
  ConfigurePolicyHandler configurePolicyHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      InventoryJournalStorePort journalStore,
      PeerLaneGatewayPort peerGateway,
      Clock clock) {
    return new ConfigurePolicyHandler(
        laneEngine, publisher, ownership, journalStore, peerGateway, clock);
  }

  @Bean
  ReserveInventoryHandler reserveInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      HashPort hashPort,
      InventoryIdGenerator idGenerator,
      AuthorizationLeaseVerifierPort leaseVerifier,
      CallerContextPort callerContext,
      Clock clock) {
    return new ReserveInventoryHandler(
        laneEngine,
        publisher,
        ownership,
        hashPort,
        idGenerator,
        clock,
        leaseVerifier,
        callerContext);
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
      PeerLaneGatewayPort peerGateway,
      Clock clock) {
    return new ExecuteEscrowTransferHandler(
        laneEngine, publisher, ownership, journalStore, peerGateway, clock);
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
      DurableMutationPublisherPort publisher,
      LaneGroupParallelRunnerPort laneGroupParallelRunner,
      InventoryMetricsPort inventoryMetrics,
      InventoryLaneEnginePort laneEngine,
      Clock clock) {
    return new ProcessHandoffHandler(
        fifoQueue,
        journalStore,
        reconstructor,
        idGenerator,
        clock,
        ProcessHandoffHandler.DEFAULT_SNAPSHOT_INTERVAL,
        publisher,
        laneGroupParallelRunner,
        inventoryMetrics,
        laneEngine);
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
      InventoryMetricsPort inventoryMetrics,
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
        clock,
        inventoryMetrics);
  }

  @Bean
  GetReservationOperationHandler getReservationOperationHandler(
      InventoryJournalStorePort journalStore,
      InventoryLaneEnginePort laneEngine,
      CallerContextPort callerContext) {
    return new GetReservationOperationHandler(journalStore, laneEngine, callerContext);
  }

  @Bean
  GetPerformanceInventoryHandler getPerformanceInventoryHandler(
      InventoryLaneEnginePort laneEngine, InventoryJournalStorePort journalStore, Clock clock) {
    return new GetPerformanceInventoryHandler(laneEngine, journalStore, clock);
  }
}
