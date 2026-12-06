package ticketing.payment.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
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
import ticketing.payment.modules.payment.application.commands.authorizesaferelease.AuthorizeSafeReleaseHandler;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateHandler;
import ticketing.payment.modules.payment.application.commands.initiateattempt.InitiateAttemptHandler;
import ticketing.payment.modules.payment.application.commands.preparesession.PrepareSessionHandler;
import ticketing.payment.modules.payment.application.commands.receiveproviderwebhook.ReceiveProviderWebhookHandler;
import ticketing.payment.modules.payment.application.commands.reconcileattempt.ReconcileAttemptHandler;
import ticketing.payment.modules.payment.application.commands.requestrefund.RequestRefundHandler;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentIdGenerator;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentMetricsPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderRegistry;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentReadPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.application.queries.getpaymentsessionbybooking.GetPaymentSessionByBookingHandler;
import ticketing.payment.modules.payment.application.queries.listpaymentproviders.ListPaymentProvidersHandler;
import ticketing.payment.modules.payment.application.queries.listquarantinedpayments.ListQuarantinedPaymentsHandler;
import ticketing.payment.modules.payment.infrastructure.grpc.PaymentGrpcServer;
import ticketing.payment.modules.payment.infrastructure.messaging.PaymentMessagingRuntimeWorker;
import ticketing.payment.modules.payment.infrastructure.observability.MicrometerPaymentMetricsAdapter;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.JpaPaymentReadDao;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.JpaPaymentSessionRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataClosureTombstoneRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentAttemptRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxDeadLetterRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxGroupBarrierRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxRetryStateRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentKafkaOutboxCursorRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentKafkaOutboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentOutboxGroupCursorRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentOutboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentQuarantineRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentSchedulerLeaseRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentSessionRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPerformancePaymentGateRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataRefundOperationRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataReleaseAuthorizationRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataWebhookInboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.UuidPaymentIdGenerator;
import ticketing.payment.modules.payment.infrastructure.providers.ConfiguredPaymentProviderRegistry;
import ticketing.payment.modules.payment.infrastructure.providers.StripePaymentProviderAdapter;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

@Configuration
public class PaymentModuleConfiguration {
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
  PaymentIdGenerator paymentIdGenerator() {
    return new UuidPaymentIdGenerator();
  }

  @Bean
  PaymentProviderRegistry paymentProviderRegistry(
      List<PaymentProviderPort> providerAdapters,
      StripeProviderProperties stripeProps,
      ObjectMapper objectMapper) {
    List<PaymentProviderPort> all = new ArrayList<>(providerAdapters);
    if (stripeProps.isConfigured()) {
      all.add(
          new StripePaymentProviderAdapter(
              stripeProps.secretKey(),
              stripeProps.webhookSigningSecret(),
              stripeProps.effectiveApiBaseUrl(),
              stripeProps.egressGatewayUrl(),
              stripeProps.effectiveEgressAuthToken(),
              stripeProps.effectiveToleranceSeconds(),
              objectMapper));
    }
    return new ConfiguredPaymentProviderRegistry(all);
  }

  @Bean
  PaymentMetricsPort paymentMetricsPort(MeterRegistry meterRegistry) {
    return new MicrometerPaymentMetricsAdapter(meterRegistry);
  }

  @Bean
  PaymentSessionRepository paymentSessionRepository(
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      SpringDataClosureTombstoneRepository tombstoneRepository,
      SpringDataPerformancePaymentGateRepository performanceGateRepository,
      SpringDataWebhookInboxRepository webhookInboxRepository,
      SpringDataPaymentQuarantineRepository quarantineRepository,
      SpringDataRefundOperationRepository refundRepository,
      SpringDataReleaseAuthorizationRepository releaseAuthorizationRepository,
      SpringDataPaymentOutboxRepository outboxRepository,
      SpringDataPaymentOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataPaymentKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataPaymentKafkaOutboxCursorRepository kafkaCursorRepository,
      PaymentMetricsPort metrics,
      Clock clock,
      MeterRegistry meterRegistry) {
    Gauge.builder(
            "ticketing_payment_unknown_attempts_past_deadline_seconds",
            attemptRepository,
            repo -> {
              Instant oldestUnknown = repo.findOldestUnknownAttemptUpdatedAt();
              if (oldestUnknown == null) {
                return 0.0;
              }
              return Math.max(0.0, Duration.between(oldestUnknown, clock.instant()).toSeconds());
            })
        .register(meterRegistry);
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
    return new JpaPaymentSessionRepository(
        sessionRepository,
        attemptRepository,
        tombstoneRepository,
        performanceGateRepository,
        webhookInboxRepository,
        quarantineRepository,
        refundRepository,
        releaseAuthorizationRepository,
        outboxRepository,
        sqsCursorRepository,
        kafkaOutboxRepository,
        kafkaCursorRepository,
        metrics,
        clock);
  }

  @Bean
  PaymentReadPort paymentReadPort(
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      SpringDataPaymentQuarantineRepository quarantineRepository,
      SpringDataPerformancePaymentGateRepository performanceGateRepository) {
    return new JpaPaymentReadDao(
        sessionRepository, attemptRepository, quarantineRepository, performanceGateRepository);
  }

  @Bean
  ListPaymentProvidersHandler listPaymentProvidersHandler(
      PaymentProviderRegistry providerRegistry) {
    return new ListPaymentProvidersHandler(providerRegistry);
  }

  @Bean
  GetPaymentSessionByBookingHandler getPaymentSessionByBookingHandler(PaymentReadPort readPort) {
    return new GetPaymentSessionByBookingHandler(readPort);
  }

  @Bean
  CloseInitiationGateHandler closeInitiationGateHandler(
      PaymentSessionRepository sessionRepository, TransactionRunner transactions, Clock clock) {
    return new CloseInitiationGateHandler(sessionRepository, transactions, clock);
  }

  @Bean
  ReceiveProviderWebhookHandler receiveProviderWebhookHandler(
      PaymentProviderRegistry providerRegistry,
      PaymentSessionRepository sessionRepository,
      TransactionRunner transactions,
      Clock clock) {
    return new ReceiveProviderWebhookHandler(
        providerRegistry, sessionRepository, transactions, clock);
  }

  @Bean
  ListQuarantinedPaymentsHandler listQuarantinedPaymentsHandler(PaymentReadPort readPort) {
    return new ListQuarantinedPaymentsHandler(readPort);
  }

  @Bean
  PrepareSessionHandler prepareSessionHandler(
      PaymentSessionRepository repository,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new PrepareSessionHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  InitiateAttemptHandler initiateAttemptHandler(
      PaymentSessionRepository repository,
      PaymentProviderRegistry providerRegistry,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      PaymentMetricsPort metrics) {
    return new InitiateAttemptHandler(
        repository, providerRegistry, idGenerator, transactions, clock, metrics);
  }

  @Bean
  ReconcileAttemptHandler reconcileAttemptHandler(
      PaymentSessionRepository repository,
      PaymentProviderRegistry providerRegistry,
      TransactionRunner transactions,
      Clock clock) {
    return new ReconcileAttemptHandler(repository, providerRegistry, transactions, clock);
  }

  @Bean
  AuthorizeSafeReleaseHandler authorizeSafeReleaseHandler(
      PaymentSessionRepository repository,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new AuthorizeSafeReleaseHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  RequestRefundHandler requestRefundHandler(
      PaymentSessionRepository repository,
      PaymentProviderRegistry providerRegistry,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new RequestRefundHandler(repository, providerRegistry, idGenerator, transactions, clock);
  }

  @Bean(destroyMethod = "close")
  @Profile("!test")
  SqsClient paymentSqsClient(PaymentInfrastructureProperties props) {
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
  KafkaTemplate<String, String> paymentKafkaTemplate(PaymentInfrastructureProperties props) {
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
  PaymentGrpcServer paymentGrpcServer(
      PaymentInfrastructureProperties props, PaymentReadPort paymentReadPort) {
    return new PaymentGrpcServer(
        props.effectiveGrpcBindAddress(),
        props.effectiveGrpcPort(),
        props.effectiveGrpcInternalAuthToken(),
        paymentReadPort);
  }

  @Bean
  @Profile("!test")
  PaymentMessagingRuntimeWorker paymentMessagingRuntimeWorker(
      PaymentInfrastructureProperties props,
      SpringDataPaymentOutboxRepository outboxRepository,
      SpringDataPaymentOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataPaymentKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataPaymentKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataPaymentInboxRepository inboxRepository,
      SpringDataPaymentInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataPaymentInboxRetryStateRepository retryStateRepository,
      SpringDataPaymentInboxDeadLetterRepository deadLetterRepository,
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      SpringDataRefundOperationRepository refundRepository,
      SpringDataPaymentSchedulerLeaseRepository leaseRepository,
      PaymentSessionRepository paymentSessionRepository,
      TransactionRunner transactions,
      PrepareSessionHandler prepareSessionHandler,
      CloseInitiationGateHandler closeGateHandler,
      AuthorizeSafeReleaseHandler safeReleaseHandler,
      RequestRefundHandler requestRefundHandler,
      ReconcileAttemptHandler reconcileAttemptHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock) {
    return new PaymentMessagingRuntimeWorker(
        props.workersEnabled(),
        props.effectiveKafkaRelayEnabled(),
        outboxRepository,
        sqsCursorRepository,
        kafkaOutboxRepository,
        kafkaCursorRepository,
        inboxRepository,
        groupBarrierRepository,
        retryStateRepository,
        deadLetterRepository,
        sessionRepository,
        attemptRepository,
        refundRepository,
        leaseRepository,
        paymentSessionRepository,
        transactions,
        prepareSessionHandler,
        closeGateHandler,
        safeReleaseHandler,
        requestRefundHandler,
        reconcileAttemptHandler,
        sqsClient,
        kafkaTemplate,
        objectMapper,
        clock,
        props.effectiveCommandsQueueName(),
        props.effectiveCatalogRepliesQueueName(),
        props.effectiveEventsTopic());
  }
}
