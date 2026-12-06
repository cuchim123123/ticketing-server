package ticketing.inventoryreservation.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.InMemoryFifoHandoffQueue;

/** Test-only in-memory adapter wiring isolated strictly in {@code src/test}. */
@TestConfiguration
public class InventoryTestConfiguration {
  @Bean
  InventoryLaneEnginePort testInMemoryLaneEngine(HashPort hashPort, ObjectMapper objectMapper) {
    return new InMemoryLuaLaneEngine(hashPort, objectMapper);
  }

  @Bean
  FifoHandoffQueuePort testInMemoryFifoQueue() {
    return new InMemoryFifoHandoffQueue();
  }

  @Bean
  InventoryJournalStorePort testInMemoryJournalStore(HashPort hashPort, ObjectMapper objectMapper) {
    return new InMemoryInventoryJournalStore(hashPort, objectMapper);
  }
}
