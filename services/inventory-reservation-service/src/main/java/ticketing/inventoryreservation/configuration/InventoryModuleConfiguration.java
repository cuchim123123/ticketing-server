package ticketing.inventoryreservation.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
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
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.queries.getreservationoperation.GetReservationOperationHandler;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.UuidInventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaScriptRegistry;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.InMemoryFifoHandoffQueue;

@Configuration
public class InventoryModuleConfiguration {
  @Bean
  Clock systemClock() {
    return Clock.systemUTC();
  }

  @Bean
  RsaJwtVerifier rsaJwtVerifier(SecurityProperties props, ObjectMapper objectMapper) {
    return new RsaJwtVerifier(
        props.issuer(), props.audience(), props.publicKeyPem(), props.jwksUri(), objectMapper);
  }

  @Bean
  BearerAuthFilter bearerAuthFilter(RsaJwtVerifier jwtVerifier, Clock clock) {
    return new BearerAuthFilter(jwtVerifier, clock);
  }

  @Bean
  HashPort hashPort() {
    return new Sha256HashAdapter();
  }

  @Bean
  InventoryIdGenerator inventoryIdGenerator() {
    return new UuidInventoryIdGenerator();
  }

  @Bean
  RedisLuaScriptRegistry redisLuaScriptRegistry() {
    return new RedisLuaScriptRegistry();
  }

  @Bean
  InventoryLaneEnginePort inventoryLaneEnginePort(HashPort hashPort) {
    return new InMemoryLuaLaneEngine(hashPort);
  }

  @Bean
  FifoHandoffQueuePort fifoHandoffQueuePort() {
    return new InMemoryFifoHandoffQueue();
  }

  @Bean
  InventoryJournalStorePort inventoryJournalStorePort() {
    return new InMemoryInventoryJournalStore();
  }

  @Bean
  InitializeInventoryHandler initializeInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new InitializeInventoryHandler(
        laneEngine, fifoQueue, journalStore, "inventory-node-1", 300, clock);
  }

  @Bean
  ConfigurePolicyHandler configurePolicyHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new ConfigurePolicyHandler(laneEngine, fifoQueue, journalStore, clock);
  }

  @Bean
  ReserveInventoryHandler reserveInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      HashPort hashPort,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    return new ReserveInventoryHandler(
        laneEngine, fifoQueue, journalStore, hashPort, idGenerator, clock);
  }

  @Bean
  CommitReservationHandler commitReservationHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new CommitReservationHandler(laneEngine, fifoQueue, journalStore, clock);
  }

  @Bean
  ReleaseReservationHandler releaseReservationHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new ReleaseReservationHandler(laneEngine, fifoQueue, journalStore, clock);
  }

  @Bean
  FinalizeGuardHandler finalizeGuardHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new FinalizeGuardHandler(laneEngine, fifoQueue, journalStore, clock);
  }

  @Bean
  RestoreOrRetireHandler restoreOrRetireHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new RestoreOrRetireHandler(laneEngine, fifoQueue, journalStore, clock);
  }

  @Bean
  ExecuteEscrowTransferHandler executeEscrowTransferHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new ExecuteEscrowTransferHandler(laneEngine, fifoQueue, journalStore, clock);
  }

  @Bean
  ManageGrantBindingHandler manageGrantBindingHandler(
      InventoryLaneEnginePort laneEngine, InventoryJournalStorePort journalStore, Clock clock) {
    return new ManageGrantBindingHandler(laneEngine, journalStore, clock);
  }

  @Bean
  ProcessHandoffHandler processHandoffHandler(
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      InventoryLaneEnginePort laneEngine,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    return new ProcessHandoffHandler(fifoQueue, journalStore, laneEngine, idGenerator, clock);
  }

  @Bean
  RecoverLaneHandler recoverLaneHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      ProcessHandoffHandler processHandoffHandler,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    return new RecoverLaneHandler(
        laneEngine, fifoQueue, journalStore, processHandoffHandler, idGenerator, clock);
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
