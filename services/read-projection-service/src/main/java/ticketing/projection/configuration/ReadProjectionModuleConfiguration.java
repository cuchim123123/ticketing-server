package ticketing.projection.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot.ApplyAvailabilitySnapshotHandler;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventHandler;
import ticketing.projection.modules.readmodel.application.commands.executeshadowrebuild.ExecuteShadowRebuildHandler;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.RealtimeBrokerPort;
import ticketing.projection.modules.readmodel.application.queries.getbookingstreamsnapshot.GetBookingStreamSnapshotHandler;
import ticketing.projection.modules.readmodel.application.queries.getofferavailability.GetOfferAvailabilityHandler;
import ticketing.projection.modules.readmodel.application.queries.getpubliccatalogsnapshot.GetPublicCatalogSnapshotHandler;
import ticketing.projection.modules.readmodel.domain.policies.OfferAvailabilityPolicy;
import ticketing.projection.modules.readmodel.infrastructure.realtime.InProcessRealtimeBroker;
import ticketing.projection.modules.readmodel.infrastructure.store.GenerationFencedPublicSnapshotStore;
import ticketing.projection.modules.readmodel.infrastructure.store.InMemoryGenerationProjectionStore;

@Configuration
public class ReadProjectionModuleConfiguration {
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
  ProjectionStorePort projectionStorePort() {
    return new InMemoryGenerationProjectionStore();
  }

  @Bean
  PublicSnapshotStorePort publicSnapshotStorePort() {
    return new GenerationFencedPublicSnapshotStore();
  }

  @Bean
  RealtimeBrokerPort realtimeBrokerPort() {
    return new InProcessRealtimeBroker();
  }

  @Bean
  OfferAvailabilityPolicy offerAvailabilityPolicy() {
    return new OfferAvailabilityPolicy();
  }

  @Bean
  ApplyCatalogEventHandler applyCatalogEventHandler(ProjectionStorePort store, Clock clock) {
    return new ApplyCatalogEventHandler(store, clock);
  }

  @Bean
  ApplyCampaignEventHandler applyCampaignEventHandler(
      ProjectionStorePort store, PublicSnapshotStorePort snapshotStore, Clock clock) {
    return new ApplyCampaignEventHandler(store, snapshotStore, clock);
  }

  @Bean
  ApplyAvailabilitySnapshotHandler applyAvailabilitySnapshotHandler(
      ProjectionStorePort store,
      PublicSnapshotStorePort snapshotStore,
      OfferAvailabilityPolicy policy,
      Clock clock) {
    return new ApplyAvailabilitySnapshotHandler(store, snapshotStore, policy, clock);
  }

  @Bean
  ApplyBookingEventHandler applyBookingEventHandler(
      ProjectionStorePort store, RealtimeBrokerPort broker, Clock clock) {
    return new ApplyBookingEventHandler(store, broker, clock);
  }

  @Bean
  ExecuteShadowRebuildHandler executeShadowRebuildHandler(
      ProjectionStorePort store, PublicSnapshotStorePort snapshotStore, Clock clock) {
    return new ExecuteShadowRebuildHandler(store, snapshotStore, clock);
  }

  @Bean
  GetPublicCatalogSnapshotHandler getPublicCatalogSnapshotHandler(ProjectionStorePort store) {
    return new GetPublicCatalogSnapshotHandler(store);
  }

  @Bean
  GetOfferAvailabilityHandler getOfferAvailabilityHandler(ProjectionStorePort store) {
    return new GetOfferAvailabilityHandler(store);
  }

  @Bean
  GetBookingStreamSnapshotHandler getBookingStreamSnapshotHandler(ProjectionStorePort store) {
    return new GetBookingStreamSnapshotHandler(store);
  }

  @Bean
  FilterRegistrationBean<ProjectionAuthAndSseFilter> projectionAuthAndSseFilter(
      RsaJwtVerifier jwtVerifier,
      GetBookingStreamSnapshotHandler streamSnapshotHandler,
      RealtimeBrokerPort realtimeBroker,
      ObjectMapper objectMapper,
      Clock clock) {
    FilterRegistrationBean<ProjectionAuthAndSseFilter> reg = new FilterRegistrationBean<>();
    reg.setFilter(
        new ProjectionAuthAndSseFilter(
            jwtVerifier, streamSnapshotHandler, realtimeBroker, objectMapper, clock));
    reg.addUrlPatterns("/*");
    reg.setOrder(1);
    return reg;
  }
}
