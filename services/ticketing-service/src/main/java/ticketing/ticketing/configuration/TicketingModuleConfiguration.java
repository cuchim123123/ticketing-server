package ticketing.ticketing.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.SqsClientBuilder;
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementHandler;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsHandler;
import ticketing.ticketing.modules.ticket.application.commands.redeemticket.RedeemTicketHandler;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.ports.outbound.QrCredentialSignerPort;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketReadPort;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingIdGenerator;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingMetricsPort;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.application.queries.getticketcredential.GetTicketCredentialHandler;
import ticketing.ticketing.modules.ticket.application.queries.listcustomertickets.ListCustomerTicketsHandler;
import ticketing.ticketing.modules.ticket.infrastructure.crypto.Es256QrCredentialSigner;
import ticketing.ticketing.modules.ticket.infrastructure.crypto.UuidTicketingIdGenerator;
import ticketing.ticketing.modules.ticket.infrastructure.grpc.TicketingGrpcServer;
import ticketing.ticketing.modules.ticket.infrastructure.messaging.TicketingMessagingRuntimeWorker;
import ticketing.ticketing.modules.ticket.infrastructure.observability.MicrometerTicketingMetricsAdapter;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.JpaTicketReadDao;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.JpaTicketingRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataBookingEntitlementRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataPerformanceGateRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketCheckInRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxDeadLetterRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxGroupBarrierRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxRetryStateRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingKafkaOutboxCursorRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingKafkaOutboxRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingOutboxGroupCursorRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingOutboxRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingSchedulerLeaseRepository;
import ticketing.ticketing.sharedkernel.transaction.TransactionRunner;

@Configuration
public class TicketingModuleConfiguration {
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
  TicketingIdGenerator ticketingIdGenerator() {
    return new UuidTicketingIdGenerator();
  }

  @Bean
  QrCredentialSignerPort qrCredentialSignerPort(
      TicketingSigningProperties signingProps, Environment environment, ObjectMapper objectMapper) {
    boolean testProfile =
        Arrays.asList(environment.getActiveProfiles()).contains("test")
            || signingProps.allowEphemeralKey();
    return new Es256QrCredentialSigner(
        signingProps.effectiveKeyId(),
        signingProps.privateKeyPem(),
        signingProps.publicKeyPem(),
        signingProps.verificationPublicKeysPem(),
        testProfile,
        objectMapper);
  }

  @Bean
  TicketingMetricsPort ticketingMetricsPort(MeterRegistry meterRegistry) {
    return new MicrometerTicketingMetricsAdapter(meterRegistry);
  }

  @Bean
  TicketingRepository ticketingRepository(
      SpringDataPerformanceGateRepository gateRepo,
      SpringDataBookingEntitlementRepository entitlementRepo,
      SpringDataTicketRepository ticketRepo,
      SpringDataTicketCheckInRepository checkInRepo,
      SpringDataTicketingOutboxRepository outboxRepo,
      SpringDataTicketingInboxRepository inboxRepo,
      SpringDataTicketingOutboxGroupCursorRepository sqsCursorRepo,
      SpringDataTicketingKafkaOutboxRepository kafkaOutboxRepo,
      SpringDataTicketingKafkaOutboxCursorRepository kafkaCursorRepo,
      Clock clock,
      MeterRegistry meterRegistry) {
    Gauge.builder(
            "ticketing_outbox_oldest_unpublished_seconds",
            outboxRepo,
            repo -> {
              Instant oldest = repo.findOldestPendingOccurredAt();
              if (oldest == null) {
                return 0.0;
              }
              return Math.max(0.0, Duration.between(oldest, clock.instant()).toSeconds());
            })
        .register(meterRegistry);
    return new JpaTicketingRepository(
        gateRepo,
        entitlementRepo,
        ticketRepo,
        checkInRepo,
        outboxRepo,
        inboxRepo,
        sqsCursorRepo,
        kafkaOutboxRepo,
        kafkaCursorRepo);
  }

  @Bean
  TicketReadPort ticketReadPort(
      SpringDataTicketRepository ticketRepo,
      SpringDataBookingEntitlementRepository entitlementRepo,
      SpringDataPerformanceGateRepository gateRepo) {
    return new JpaTicketReadDao(ticketRepo, entitlementRepo, gateRepo);
  }

  @Bean
  RegisterPerformanceGateHandler registerPerformanceGateHandler(
      TicketingRepository repository, TransactionRunner transactions, Clock clock) {
    return new RegisterPerformanceGateHandler(repository, transactions, clock);
  }

  @Bean
  ClosePerformanceGateHandler closePerformanceGateHandler(
      TicketingRepository repository,
      TicketingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new ClosePerformanceGateHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  BlockBookingEntitlementHandler blockBookingEntitlementHandler(
      TicketingRepository repository,
      TicketingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new BlockBookingEntitlementHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  IssueTicketsHandler issueTicketsHandler(
      TicketingRepository repository,
      QrCredentialSignerPort signer,
      TicketingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      TicketingMetricsPort metrics) {
    return new IssueTicketsHandler(repository, signer, idGenerator, transactions, clock, metrics);
  }

  @Bean
  RedeemTicketHandler redeemTicketHandler(
      TicketingRepository repository,
      QrCredentialSignerPort signer,
      TransactionRunner transactions,
      Clock clock) {
    return new RedeemTicketHandler(repository, signer, transactions, clock);
  }

  @Bean
  GetTicketCredentialHandler getTicketCredentialHandler(TicketReadPort readPort, Clock clock) {
    return new GetTicketCredentialHandler(readPort, clock);
  }

  @Bean
  ListCustomerTicketsHandler listCustomerTicketsHandler(TicketReadPort readPort) {
    return new ListCustomerTicketsHandler(readPort);
  }

  @Bean(destroyMethod = "close")
  @Profile("!test")
  SqsClient ticketingSqsClient(TicketingInfrastructureProperties props) {
    SqsClientBuilder builder = SqsClient.builder().region(Region.of(props.effectiveAwsRegion()));
    if (!props.effectiveSqsEndpoint().isBlank()) {
      builder.endpointOverride(URI.create(props.effectiveSqsEndpoint()));
    }
    if (!props.effectiveAwsAccessKey().isBlank() && !props.effectiveAwsSecretKey().isBlank()) {
      builder.credentialsProvider(
          StaticCredentialsProvider.create(
              AwsBasicCredentials.create(
                  props.effectiveAwsAccessKey(), props.effectiveAwsSecretKey())));
    }
    return builder.build();
  }

  @Bean
  @Profile("!test")
  KafkaTemplate<String, String> ticketingKafkaTemplate(TicketingInfrastructureProperties props) {
    return new KafkaTemplate<>(
        new DefaultKafkaProducerFactory<>(
            Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                props.effectiveKafkaBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class,
                ProducerConfig.ACKS_CONFIG,
                "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
                true,
                ProducerConfig.RETRIES_CONFIG,
                3)));
  }

  @Bean
  @Profile("!test")
  TicketingGrpcServer ticketingGrpcServer(
      TicketingInfrastructureProperties props, TicketReadPort ticketReadPort) {
    return new TicketingGrpcServer(
        props.effectiveGrpcBindAddress(),
        props.effectiveGrpcPort(),
        props.effectiveGrpcInternalAuthToken(),
        ticketReadPort);
  }

  @Bean
  @Profile("!test")
  TicketingMessagingRuntimeWorker ticketingMessagingRuntimeWorker(
      TicketingInfrastructureProperties props,
      SpringDataTicketingOutboxRepository outboxRepository,
      SpringDataTicketingOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataTicketingKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataTicketingKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataTicketingInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataTicketingInboxRetryStateRepository retryStateRepository,
      SpringDataTicketingInboxDeadLetterRepository deadLetterRepository,
      SpringDataTicketingSchedulerLeaseRepository leaseRepository,
      TicketingRepository ticketingRepository,
      TransactionRunner transactions,
      RegisterPerformanceGateHandler registerGateHandler,
      IssueTicketsHandler issueTicketsHandler,
      BlockBookingEntitlementHandler blockEntitlementHandler,
      ClosePerformanceGateHandler closeGateHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock) {
    return new TicketingMessagingRuntimeWorker(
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
        ticketingRepository,
        transactions,
        registerGateHandler,
        issueTicketsHandler,
        blockEntitlementHandler,
        closeGateHandler,
        sqsClient,
        kafkaTemplate,
        objectMapper,
        clock,
        props.effectiveCommandsQueueName(),
        props.effectiveCatalogRepliesQueueName(),
        props.effectiveEventsTopic());
  }
}
