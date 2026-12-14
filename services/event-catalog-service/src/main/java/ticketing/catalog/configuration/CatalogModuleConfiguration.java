package ticketing.catalog.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.SqsClientBuilder;
import ticketing.catalog.modules.event.application.commands.createevent.CreateEventHandler;
import ticketing.catalog.modules.event.application.commands.updateevent.UpdateEventHandler;
import ticketing.catalog.modules.event.application.ports.outbound.EventIdGenerator;
import ticketing.catalog.modules.event.application.ports.outbound.EventOutboxPort;
import ticketing.catalog.modules.event.application.ports.outbound.EventReadPort;
import ticketing.catalog.modules.event.application.ports.outbound.EventRepository;
import ticketing.catalog.modules.event.application.queries.getevent.GetEventHandler;
import ticketing.catalog.modules.event.application.queries.listevents.ListEventsHandler;
import ticketing.catalog.modules.event.infrastructure.persistence.postgres.EventUuidGenerator;
import ticketing.catalog.modules.event.infrastructure.persistence.postgres.JpaEventOutboxAdapter;
import ticketing.catalog.modules.event.infrastructure.persistence.postgres.JpaEventReadDao;
import ticketing.catalog.modules.event.infrastructure.persistence.postgres.JpaEventRepository;
import ticketing.catalog.modules.event.infrastructure.persistence.postgres.SpringDataEventRepository;
import ticketing.catalog.modules.performance.application.commands.amendticketcategorydraft.AmendTicketCategoryDraftHandler;
import ticketing.catalog.modules.performance.application.commands.completeperformancepublication.CompletePerformancePublicationHandler;
import ticketing.catalog.modules.performance.application.commands.configureticketcategory.ConfigureTicketCategoryHandler;
import ticketing.catalog.modules.performance.application.commands.createperformance.CreatePerformanceHandler;
import ticketing.catalog.modules.performance.application.commands.initiateperformancecancellation.InitiatePerformanceCancellationHandler;
import ticketing.catalog.modules.performance.application.commands.publishperformance.PublishPerformanceHandler;
import ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack.RecordCancellationBarrierAckHandler;
import ticketing.catalog.modules.performance.application.commands.recordreschedulebarrierack.RecordRescheduleBarrierAckHandler;
import ticketing.catalog.modules.performance.application.commands.rescheduleperformance.ReschedulePerformanceHandler;
import ticketing.catalog.modules.performance.application.commands.updateperformancedraft.UpdatePerformanceDraftHandler;
import ticketing.catalog.modules.performance.application.ports.outbound.CatalogReferenceReader;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceIdGenerator;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceLifecyclePort;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceReadPort;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.application.queries.getperformance.GetPerformanceHandler;
import ticketing.catalog.modules.performance.application.queries.listeventperformances.ListEventPerformancesHandler;
import ticketing.catalog.modules.performance.application.queries.validatecatalogtarget.ValidateCatalogTargetHandler;
import ticketing.catalog.modules.performance.infrastructure.grpc.CatalogGrpcServer;
import ticketing.catalog.modules.performance.infrastructure.messaging.CatalogMessagingRuntimeWorker;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.JpaPerformanceLifecycleAdapter;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.JpaPerformanceReadDao;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.JpaPerformanceRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.PerformanceUuidGenerator;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogInboxDeadLetterRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogInboxGroupBarrierRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogInboxRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogInboxRetryStateRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogKafkaOutboxCursorRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogKafkaOutboxRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogOutboxGroupCursorRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogOutboxRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogSchedulerLeaseRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataPerformanceBarrierRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataPerformanceRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataTicketCategoryRepository;
import ticketing.catalog.modules.venue.application.commands.createvenue.CreateVenueHandler;
import ticketing.catalog.modules.venue.application.commands.updatevenue.UpdateVenueHandler;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueIdGenerator;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueReadPort;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueRepository;
import ticketing.catalog.modules.venue.application.queries.listvenues.ListVenuesHandler;
import ticketing.catalog.modules.venue.infrastructure.persistence.postgres.JpaVenueReadDao;
import ticketing.catalog.modules.venue.infrastructure.persistence.postgres.JpaVenueRepository;
import ticketing.catalog.modules.venue.infrastructure.persistence.postgres.SpringDataVenueRepository;
import ticketing.catalog.modules.venue.infrastructure.persistence.postgres.VenuePersistenceMapper;
import ticketing.catalog.modules.venue.infrastructure.persistence.postgres.VenueUuidGenerator;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

@Configuration
public class CatalogModuleConfiguration {
  @Bean
  Clock systemClock() {
    return Clock.systemUTC();
  }

  @Bean
  TransactionRunner transactionRunner(PlatformTransactionManager transactionManager) {
    return new SpringTransactionRunner(transactionManager);
  }

  @Bean
  RsaJwtVerifier rsaJwtVerifier(SecurityProperties props, ObjectMapper objectMapper) {
    return new RsaJwtVerifier(
        props.issuer(), props.audience(), props.publicKeyPem(), props.jwksUri(), objectMapper);
  }

  @Bean
  BearerTokenFilter bearerTokenFilter(RsaJwtVerifier jwtVerifier, Clock clock) {
    return new BearerTokenFilter(jwtVerifier, clock);
  }

  @Bean
  VenueRepository venueRepository(SpringDataVenueRepository springRepository) {
    return new JpaVenueRepository(springRepository, new VenuePersistenceMapper());
  }

  @Bean
  VenueReadPort venueReadPort(SpringDataVenueRepository springRepository) {
    return new JpaVenueReadDao(springRepository);
  }

  @Bean
  VenueIdGenerator venueIdGenerator() {
    return new VenueUuidGenerator();
  }

  @Bean
  CreateVenueHandler createVenueHandler(
      VenueRepository venueRepository,
      VenueIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new CreateVenueHandler(venueRepository, idGenerator, transactions, clock);
  }

  @Bean
  UpdateVenueHandler updateVenueHandler(
      VenueRepository venueRepository, TransactionRunner transactions, Clock clock) {
    return new UpdateVenueHandler(venueRepository, transactions, clock);
  }

  @Bean
  ListVenuesHandler listVenuesHandler(VenueReadPort venueReadPort) {
    return new ListVenuesHandler(venueReadPort);
  }

  @Bean
  EventRepository eventRepository(SpringDataEventRepository springRepository) {
    return new JpaEventRepository(springRepository);
  }

  @Bean
  EventReadPort eventReadPort(SpringDataEventRepository springRepository) {
    return new JpaEventReadDao(springRepository);
  }

  @Bean
  EventIdGenerator eventIdGenerator() {
    return new EventUuidGenerator();
  }

  @Bean
  EventOutboxPort eventOutboxPort(SpringDataEventRepository springRepository) {
    return new JpaEventOutboxAdapter(springRepository);
  }

  @Bean
  CreateEventHandler createEventHandler(
      EventRepository eventRepository,
      EventOutboxPort eventOutboxPort,
      EventIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new CreateEventHandler(
        eventRepository, eventOutboxPort, idGenerator, transactions, clock);
  }

  @Bean
  UpdateEventHandler updateEventHandler(
      EventRepository eventRepository,
      EventOutboxPort eventOutboxPort,
      TransactionRunner transactions,
      Clock clock) {
    return new UpdateEventHandler(eventRepository, eventOutboxPort, transactions, clock);
  }

  @Bean
  GetEventHandler getEventHandler(EventReadPort eventReadPort) {
    return new GetEventHandler(eventReadPort);
  }

  @Bean
  ListEventsHandler listEventsHandler(EventReadPort eventReadPort) {
    return new ListEventsHandler(eventReadPort);
  }

  @Bean
  JpaPerformanceRepository jpaPerformanceRepository(
      SpringDataPerformanceRepository performanceRepository,
      SpringDataTicketCategoryRepository categoryRepository) {
    return new JpaPerformanceRepository(performanceRepository, categoryRepository);
  }

  @Bean
  PerformanceReadPort performanceReadPort(
      SpringDataPerformanceRepository performanceRepository,
      SpringDataTicketCategoryRepository categoryRepository) {
    return new JpaPerformanceReadDao(performanceRepository, categoryRepository);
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
      TransactionRunner transactions,
      Clock clock) {
    return new CreatePerformanceHandler(
        performanceRepository, referenceReader, idGenerator, transactions, clock);
  }

  @Bean
  UpdatePerformanceDraftHandler updatePerformanceDraftHandler(
      PerformanceRepository performanceRepository,
      CatalogReferenceReader referenceReader,
      TransactionRunner transactions,
      Clock clock) {
    return new UpdatePerformanceDraftHandler(
        performanceRepository, referenceReader, transactions, clock);
  }

  @Bean
  ConfigureTicketCategoryHandler configureTicketCategoryHandler(
      PerformanceRepository performanceRepository,
      PerformanceIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new ConfigureTicketCategoryHandler(
        performanceRepository, idGenerator, transactions, clock);
  }

  @Bean
  AmendTicketCategoryDraftHandler amendTicketCategoryDraftHandler(
      PerformanceRepository performanceRepository, TransactionRunner transactions, Clock clock) {
    return new AmendTicketCategoryDraftHandler(performanceRepository, transactions, clock);
  }

  @Bean
  GetPerformanceHandler getPerformanceHandler(PerformanceReadPort performanceReadPort) {
    return new GetPerformanceHandler(performanceReadPort);
  }

  @Bean
  ListEventPerformancesHandler listEventPerformancesHandler(
      PerformanceReadPort performanceReadPort) {
    return new ListEventPerformancesHandler(performanceReadPort);
  }

  @Bean
  PerformanceLifecyclePort performanceLifecyclePort(
      SpringDataCatalogOutboxRepository outboxRepository,
      SpringDataCatalogOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataCatalogKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataCatalogKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataCatalogInboxRepository inboxRepository,
      SpringDataPerformanceBarrierRepository barrierRepository,
      Clock clock,
      MeterRegistry meterRegistry) {
    Gauge.builder(
            "ticketing_outbox_oldest_unpublished_seconds",
            outboxRepository,
            repo -> {
              Instant oldest = repo.findOldestPendingOccurredAt();
              if (oldest == null) {
                return 0.0;
              }
              return Math.max(0.0, Duration.between(oldest, clock.instant()).toSeconds());
            })
        .register(meterRegistry);
    return new JpaPerformanceLifecycleAdapter(
        outboxRepository,
        sqsCursorRepository,
        kafkaOutboxRepository,
        kafkaCursorRepository,
        inboxRepository,
        barrierRepository);
  }

  @Bean
  PublishPerformanceHandler publishPerformanceHandler(
      PerformanceRepository performanceRepository,
      PerformanceLifecyclePort lifecyclePort,
      PerformanceIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new PublishPerformanceHandler(
        performanceRepository, lifecyclePort, idGenerator, transactions, clock);
  }

  @Bean
  CompletePerformancePublicationHandler completePerformancePublicationHandler(
      PerformanceRepository performanceRepository,
      PerformanceLifecyclePort lifecyclePort,
      PerformanceIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new CompletePerformancePublicationHandler(
        performanceRepository, lifecyclePort, idGenerator, transactions, clock);
  }

  @Bean
  ReschedulePerformanceHandler reschedulePerformanceHandler(
      PerformanceRepository performanceRepository,
      CatalogReferenceReader referenceReader,
      PerformanceLifecyclePort lifecyclePort,
      PerformanceIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new ReschedulePerformanceHandler(
        performanceRepository, referenceReader, lifecyclePort, idGenerator, transactions, clock);
  }

  @Bean
  InitiatePerformanceCancellationHandler initiatePerformanceCancellationHandler(
      PerformanceRepository performanceRepository,
      PerformanceLifecyclePort lifecyclePort,
      PerformanceIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new InitiatePerformanceCancellationHandler(
        performanceRepository, lifecyclePort, idGenerator, transactions, clock);
  }

  @Bean
  RecordCancellationBarrierAckHandler recordCancellationBarrierAckHandler(
      PerformanceRepository performanceRepository,
      PerformanceLifecyclePort lifecyclePort,
      PerformanceIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new RecordCancellationBarrierAckHandler(
        performanceRepository, lifecyclePort, idGenerator, transactions, clock);
  }

  @Bean
  RecordRescheduleBarrierAckHandler recordRescheduleBarrierAckHandler(
      PerformanceRepository performanceRepository,
      PerformanceLifecyclePort lifecyclePort,
      PerformanceIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new RecordRescheduleBarrierAckHandler(
        performanceRepository, lifecyclePort, idGenerator, transactions, clock);
  }

  @Bean
  ValidateCatalogTargetHandler validateCatalogTargetHandler(
      PerformanceReadPort performanceReadPort) {
    return new ValidateCatalogTargetHandler(performanceReadPort);
  }

  @Bean
  @Profile("!test")
  SqsClient catalogSqsClient(CatalogInfrastructureProperties props) {
    SqsClientBuilder builder =
        SqsClient.builder()
            .region(Region.of(props.awsRegion()))
            .credentialsProvider(
                StaticCredentialsProvider.create(
                    AwsBasicCredentials.create(props.awsAccessKey(), props.awsSecretKey())));
    if (props.sqsEndpoint() != null && !props.sqsEndpoint().isBlank()) {
      builder.endpointOverride(URI.create(props.sqsEndpoint()));
    }
    return builder.build();
  }

  @Bean
  @Profile("!test")
  KafkaTemplate<String, String> catalogKafkaTemplate(CatalogInfrastructureProperties props) {
    Map<String, Object> config = new LinkedHashMap<>();
    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.kafkaBootstrapServers());
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5_000);
    config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
    config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10_000);
    return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config));
  }

  @Bean
  @Profile("!test")
  CatalogGrpcServer catalogGrpcServer(
      CatalogInfrastructureProperties props, PerformanceReadPort performanceReadPort) {
    return new CatalogGrpcServer(
        props.effectiveGrpcBindAddress(),
        props.effectiveGrpcPort(),
        props.effectiveGrpcInternalAuthToken(),
        performanceReadPort);
  }

  @Bean
  @Profile("!test")
  CatalogMessagingRuntimeWorker catalogMessagingRuntimeWorker(
      CatalogInfrastructureProperties props,
      SpringDataCatalogOutboxRepository outboxRepository,
      SpringDataCatalogOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataCatalogKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataCatalogKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataCatalogInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataCatalogInboxRetryStateRepository retryStateRepository,
      SpringDataCatalogInboxDeadLetterRepository deadLetterRepository,
      SpringDataCatalogSchedulerLeaseRepository leaseRepository,
      TransactionRunner transactions,
      CompletePerformancePublicationHandler completePublicationHandler,
      RecordCancellationBarrierAckHandler recordBarrierAckHandler,
      RecordRescheduleBarrierAckHandler recordRescheduleBarrierAckHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock) {
    return new CatalogMessagingRuntimeWorker(
        props.workersEnabled(),
        props.effectiveKafkaRelayEnabled(),
        outboxRepository,
        sqsCursorRepository,
        kafkaOutboxRepository,
        kafkaCursorRepository,
        groupBarrierRepository,
        retryStateRepository,
        deadLetterRepository,
        leaseRepository,
        transactions,
        completePublicationHandler,
        recordBarrierAckHandler,
        recordRescheduleBarrierAckHandler,
        sqsClient,
        kafkaTemplate,
        objectMapper,
        clock,
        props.repliesQueueName(),
        props.eventsTopic());
  }
}
