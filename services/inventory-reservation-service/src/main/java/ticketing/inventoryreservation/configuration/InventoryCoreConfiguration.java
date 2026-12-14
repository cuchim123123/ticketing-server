package ticketing.inventoryreservation.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ticketing.inventoryreservation.modules.inventory.application.models.AuthenticatedCaller;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.AuthorizationLeaseVerifierPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneStateReconstructorPort;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.UuidInventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.recovery.DeterministicLaneStateReconstructor;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaScriptRegistry;

/** Core shared beans (clock, JWT security, crypto, reconstructor). */
@Configuration
public class InventoryCoreConfiguration {
  @Bean
  Clock systemClock() {
    return Clock.systemUTC();
  }

  @Bean
  String processIncarnationToken() {
    return UuidInventoryIdGenerator.nextUuidV7().toString().substring(28);
  }

  @Bean
  RsaJwtVerifier rsaJwtVerifier(SecurityProperties props, ObjectMapper objectMapper) {
    return new RsaJwtVerifier(
        props.issuer(), props.audience(), props.publicKeyPem(), props.jwksUri(), objectMapper);
  }

  @Bean
  IdentityRevocationTracker identityRevocationTracker(ObjectMapper objectMapper) {
    return new IdentityRevocationTracker(objectMapper);
  }

  @Bean
  AuthorizationLeaseVerifierPort authorizationLeaseVerifierPort(
      RsaJwtVerifier jwtVerifier, IdentityRevocationTracker revocationTracker) {
    return (leaseToken, now) ->
        jwtVerifier
            .verifyWithAudience(leaseToken, "ticketing-inventory", now)
            .filter(p -> !revocationTracker.isUserRevoked(p.userId(), p.eligibilityVersion(), now))
            .map(
                p ->
                    new AuthenticatedCaller(
                        p.userId(),
                        p.roles(),
                        p.expiresAt(),
                        revocationTracker.filterActiveGroups(p.userId(), p.groups(), now),
                        p.campaignId(),
                        p.scope()));
  }

  @Bean
  BearerAuthFilter bearerAuthFilter(
      RsaJwtVerifier jwtVerifier, IdentityRevocationTracker revocationTracker, Clock clock) {
    return new BearerAuthFilter(jwtVerifier, revocationTracker, clock);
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
}
