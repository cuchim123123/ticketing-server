package ticketing.catalog.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ticketing.catalog.modules.event.application.commands.createevent.CreateEventHandler;
import ticketing.catalog.modules.event.application.commands.updateevent.UpdateEventHandler;
import ticketing.catalog.modules.event.application.ports.outbound.EventIdGenerator;
import ticketing.catalog.modules.event.application.ports.outbound.EventRepository;
import ticketing.catalog.modules.event.application.queries.getevent.GetEventHandler;
import ticketing.catalog.modules.event.application.queries.listevents.ListEventsHandler;
import ticketing.catalog.modules.event.infrastructure.persistence.postgres.EventUuidGenerator;
import ticketing.catalog.modules.event.infrastructure.persistence.postgres.JpaEventRepository;
import ticketing.catalog.modules.event.infrastructure.persistence.postgres.SpringDataEventRepository;
import ticketing.catalog.modules.performance.application.commands.amendticketcategorydraft.AmendTicketCategoryDraftHandler;
import ticketing.catalog.modules.performance.application.commands.configureticketcategory.ConfigureTicketCategoryHandler;
import ticketing.catalog.modules.performance.application.commands.createperformance.CreatePerformanceHandler;
import ticketing.catalog.modules.performance.application.commands.updateperformancedraft.UpdatePerformanceDraftHandler;
import ticketing.catalog.modules.performance.application.ports.outbound.CatalogReferenceReader;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceIdGenerator;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.application.queries.getperformance.GetPerformanceHandler;
import ticketing.catalog.modules.performance.application.queries.listeventperformances.ListEventPerformancesHandler;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.JpaPerformanceRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.PerformanceUuidGenerator;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataPerformanceRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataTicketCategoryRepository;
import ticketing.catalog.modules.venue.application.commands.createvenue.CreateVenueHandler;
import ticketing.catalog.modules.venue.application.commands.updatevenue.UpdateVenueHandler;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueIdGenerator;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueRepository;
import ticketing.catalog.modules.venue.application.queries.listvenues.ListVenuesHandler;
import ticketing.catalog.modules.venue.infrastructure.persistence.postgres.JpaVenueRepository;
import ticketing.catalog.modules.venue.infrastructure.persistence.postgres.SpringDataVenueRepository;
import ticketing.catalog.modules.venue.infrastructure.persistence.postgres.VenuePersistenceMapper;
import ticketing.catalog.modules.venue.infrastructure.persistence.postgres.VenueUuidGenerator;

@Configuration
public class CatalogModuleConfiguration {
  @Bean
  Clock systemClock() {
    return Clock.systemUTC();
  }

  @Bean
  HmacJwtVerifier hmacJwtVerifier(SecurityProperties props, ObjectMapper objectMapper) {
    return new HmacJwtVerifier(props.issuer(), props.signingSecret(), objectMapper);
  }

  @Bean
  BearerTokenFilter bearerTokenFilter(HmacJwtVerifier jwtVerifier, Clock clock) {
    return new BearerTokenFilter(jwtVerifier, clock);
  }

  @Bean
  VenueRepository venueRepository(SpringDataVenueRepository springRepository) {
    return new JpaVenueRepository(springRepository, new VenuePersistenceMapper());
  }

  @Bean
  VenueIdGenerator venueIdGenerator() {
    return new VenueUuidGenerator();
  }

  @Bean
  CreateVenueHandler createVenueHandler(
      VenueRepository venueRepository, VenueIdGenerator idGenerator, Clock clock) {
    return new CreateVenueHandler(venueRepository, idGenerator, clock);
  }

  @Bean
  UpdateVenueHandler updateVenueHandler(VenueRepository venueRepository, Clock clock) {
    return new UpdateVenueHandler(venueRepository, clock);
  }

  @Bean
  ListVenuesHandler listVenuesHandler(VenueRepository venueRepository) {
    return new ListVenuesHandler(venueRepository);
  }

  @Bean
  EventRepository eventRepository(SpringDataEventRepository springRepository) {
    return new JpaEventRepository(springRepository);
  }

  @Bean
  EventIdGenerator eventIdGenerator() {
    return new EventUuidGenerator();
  }

  @Bean
  CreateEventHandler createEventHandler(
      EventRepository eventRepository, EventIdGenerator idGenerator, Clock clock) {
    return new CreateEventHandler(eventRepository, idGenerator, clock);
  }

  @Bean
  UpdateEventHandler updateEventHandler(EventRepository eventRepository, Clock clock) {
    return new UpdateEventHandler(eventRepository, clock);
  }

  @Bean
  GetEventHandler getEventHandler(EventRepository eventRepository) {
    return new GetEventHandler(eventRepository);
  }

  @Bean
  ListEventsHandler listEventsHandler(EventRepository eventRepository) {
    return new ListEventsHandler(eventRepository);
  }

  @Bean
  JpaPerformanceRepository jpaPerformanceRepository(
      SpringDataPerformanceRepository performanceRepository,
      SpringDataTicketCategoryRepository categoryRepository) {
    return new JpaPerformanceRepository(performanceRepository, categoryRepository);
  }

  @Bean
  PerformanceIdGenerator performanceIdGenerator() {
    return new PerformanceUuidGenerator();
  }

  @Bean
  CreatePerformanceHandler createPerformanceHandler(
      PerformanceRepository performanceRepository,
      CatalogReferenceReader referenceReader,
      PerformanceIdGenerator idGenerator,
      Clock clock) {
    return new CreatePerformanceHandler(performanceRepository, referenceReader, idGenerator, clock);
  }

  @Bean
  UpdatePerformanceDraftHandler updatePerformanceDraftHandler(
      PerformanceRepository performanceRepository,
      CatalogReferenceReader referenceReader,
      Clock clock) {
    return new UpdatePerformanceDraftHandler(performanceRepository, referenceReader, clock);
  }

  @Bean
  ConfigureTicketCategoryHandler configureTicketCategoryHandler(
      PerformanceRepository performanceRepository,
      PerformanceIdGenerator idGenerator,
      Clock clock) {
    return new ConfigureTicketCategoryHandler(performanceRepository, idGenerator, clock);
  }

  @Bean
  AmendTicketCategoryDraftHandler amendTicketCategoryDraftHandler(
      PerformanceRepository performanceRepository, Clock clock) {
    return new AmendTicketCategoryDraftHandler(performanceRepository, clock);
  }

  @Bean
  GetPerformanceHandler getPerformanceHandler(PerformanceRepository performanceRepository) {
    return new GetPerformanceHandler(performanceRepository);
  }

  @Bean
  ListEventPerformancesHandler listEventPerformancesHandler(
      PerformanceRepository performanceRepository) {
    return new ListEventPerformancesHandler(performanceRepository);
  }
}
