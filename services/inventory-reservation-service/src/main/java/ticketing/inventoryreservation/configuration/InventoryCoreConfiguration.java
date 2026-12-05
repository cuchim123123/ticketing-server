package ticketing.inventoryreservation.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.util.UUID;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import ticketing.inventoryreservation.modules.inventory.application.models.AuthenticatedCaller;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.AuthorizationLeaseVerifierPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneStateReconstructorPort;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.UuidInventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.recovery.DeterministicLaneStateReconstructor;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaScriptRegistry;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.InMemoryFifoHandoffQueue;

/** Core shared beans (clock, JWT security, crypto, reconstructor) and test-only adapters. */
@Configuration
public class InventoryCoreConfiguration {
  @Bean
  Clock systemClock() {
    return Clock.systemUTC();
  }

  @Bean
  String processIncarnationToken() {
    return UUID.randomUUID().toString().substring(0, 8);
  }

  @Bean
  RsaJwtVerifier rsaJwtVerifier(SecurityProperties props, ObjectMapper objectMapper) {
    return new RsaJwtVerifier(
        props.issuer(), props.audience(), props.publicKeyPem(), props.jwksUri(), objectMapper);
  }

  @Bean
  AuthorizationLeaseVerifierPort authorizationLeaseVerifierPort(RsaJwtVerifier jwtVerifier) {
    return (leaseToken, now) ->
        jwtVerifier
            .verifyWithAudience(leaseToken, "ticketing-inventory", now)
            .map(p -> new AuthenticatedCaller(p.userId(), p.roles(), p.expiresAt()));
  }

  @Bean
  BearerAuthFilter bearerAuthFilter(RsaJwtVerifier jwtVerifier, Clock clock) {
    return new BearerAuthFilter(jwtVerifier, clock);
  }

  @Bean
  FilterRegistrationBean<BearerAuthFilter> bearerAuthFilterRegistration(
      BearerAuthFilter bearerAuthFilter) {
    FilterRegistrationBean<BearerAuthFilter> reg = new FilterRegistrationBean<>(bearerAuthFilter);
    reg.setOrder(1);
    return reg;
  }

  @Bean
  FilterRegistrationBean<LaneOwnerForwardingFilter> laneOwnerForwardingFilterRegistration(
      InventoryLaneEnginePort laneEngine,
      InventoryJournalStorePort journalStore,
      LaneOwnershipPort ownership,
      ObjectMapper objectMapper,
      Clock clock) {
    FilterRegistrationBean<LaneOwnerForwardingFilter> reg =
        new FilterRegistrationBean<>(
            new LaneOwnerForwardingFilter(
                laneEngine, journalStore, ownership, objectMapper, clock));
    reg.setOrder(2);
    return reg;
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
  LaneStateReconstructorPort laneStateReconstructor(HashPort hashPort, ObjectMapper objectMapper) {
    return new DeterministicLaneStateReconstructor(hashPort, objectMapper);
  }

  @Bean
  @Profile("test")
  InventoryLaneEnginePort testInMemoryLaneEngine(HashPort hashPort, ObjectMapper objectMapper) {
    return new InMemoryLuaLaneEngine(hashPort, objectMapper);
  }

  @Bean
  @Profile("test")
  FifoHandoffQueuePort testInMemoryFifoQueue() {
    return new InMemoryFifoHandoffQueue();
  }

  @Bean
  @Profile("test")
  InventoryJournalStorePort testInMemoryJournalStore(HashPort hashPort, ObjectMapper objectMapper) {
    return new InMemoryInventoryJournalStore(hashPort, objectMapper);
  }
}
