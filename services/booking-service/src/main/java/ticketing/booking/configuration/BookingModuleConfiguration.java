package ticketing.booking.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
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
import ticketing.booking.modules.booking.application.commands.applypaymentoutcome.ApplyPaymentOutcomeHandler;
import ticketing.booking.modules.booking.application.commands.handleentitlementresult.HandleEntitlementResultHandler;
import ticketing.booking.modules.booking.application.commands.handleorganizercancellation.HandleOrganizerCancellationHandler;
import ticketing.booking.modules.booking.application.commands.handlerefundsettled.HandleRefundSettledHandler;
import ticketing.booking.modules.booking.application.commands.materializebooking.MaterializeBookingHandler;
import ticketing.booking.modules.booking.application.commands.requestpaidcancellation.RequestPaidCancellationHandler;
import ticketing.booking.modules.booking.application.commands.startcheckout.StartCheckoutHandler;
import ticketing.booking.modules.booking.application.commands.sweepcheckincloseexceptions.SweepCheckInCloseExceptionsHandler;
import ticketing.booking.modules.booking.application.commands.sweepexpiredcheckouts.SweepExpiredCheckoutsHandler;
import ticketing.booking.modules.booking.application.commands.withdrawunpaidbooking.WithdrawUnpaidBookingHandler;
import ticketing.booking.modules.booking.application.ports.outbound.BookingIdGenerator;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMetricsPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingReadPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.application.queries.getbookingdetail.GetBookingDetailHandler;
import ticketing.booking.modules.booking.application.queries.listcustomerbookings.ListCustomerBookingsHandler;
import ticketing.booking.modules.booking.infrastructure.grpc.BookingGrpcServer;
import ticketing.booking.modules.booking.infrastructure.messaging.BookingMessagingRuntimeWorker;
import ticketing.booking.modules.booking.infrastructure.observability.MicrometerBookingMetricsAdapter;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.JpaBookingMessagingAdapter;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.JpaBookingReadDao;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.JpaBookingRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxDeadLetterRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxGroupBarrierRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxRetryStateRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingKafkaOutboxCursorRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingKafkaOutboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingLineRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingOutboxGroupCursorRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingOutboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingSchedulerLeaseRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingTimelineRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataCancellationIntentRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataOrganizerCancellationCursorRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.UuidBookingIdGenerator;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

@Configuration
public class BookingModuleConfiguration {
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
  BookingIdGenerator bookingIdGenerator() {
    return new UuidBookingIdGenerator();
  }

  @Bean
  BookingRepository bookingRepository(
      SpringDataBookingRepository bookingRepo,
      SpringDataBookingLineRepository lineRepo,
      SpringDataCancellationIntentRepository intentRepo) {
    return new JpaBookingRepository(bookingRepo, lineRepo, intentRepo);
  }

  @Bean
  BookingReadPort bookingReadPort(
      SpringDataBookingRepository bookingRepo,
      SpringDataCancellationIntentRepository intentRepo,
      SpringDataBookingTimelineRepository timelineRepo) {
    return new JpaBookingReadDao(bookingRepo, intentRepo, timelineRepo);
  }

  @Bean
  BookingMetricsPort bookingMetricsPort(MeterRegistry meterRegistry) {
    return new MicrometerBookingMetricsAdapter(meterRegistry);
  }

  @Bean
  BookingMessagingPort bookingMessagingPort(
      SpringDataBookingInboxRepository inboxRepo,
      SpringDataBookingTimelineRepository timelineRepo,
      SpringDataBookingOutboxRepository outboxRepo,
      SpringDataBookingOutboxGroupCursorRepository sqsCursorRepo,
      SpringDataBookingKafkaOutboxRepository kafkaOutboxRepo,
      SpringDataBookingKafkaOutboxCursorRepository kafkaCursorRepo,
      SpringDataOrganizerCancellationCursorRepository cancellationCursorRepo,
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
    return new JpaBookingMessagingAdapter(
        inboxRepo,
        timelineRepo,
        outboxRepo,
        sqsCursorRepo,
        kafkaOutboxRepo,
        kafkaCursorRepo,
        cancellationCursorRepo);
  }

  @Bean
  MaterializeBookingHandler materializeBookingHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      BookingMetricsPort metrics) {
    return new MaterializeBookingHandler(
        repository, messaging, idGenerator, transactions, clock, metrics);
  }

  @Bean
  StartCheckoutHandler startCheckoutHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      BookingMetricsPort metrics) {
    return new StartCheckoutHandler(
        repository, messaging, idGenerator, transactions, clock, metrics);
  }

  @Bean
  ApplyPaymentOutcomeHandler applyPaymentOutcomeHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      BookingMetricsPort metrics) {
    return new ApplyPaymentOutcomeHandler(
        repository, messaging, idGenerator, transactions, clock, metrics);
  }

  @Bean
  WithdrawUnpaidBookingHandler withdrawUnpaidBookingHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new WithdrawUnpaidBookingHandler(
        repository, messaging, idGenerator, transactions, clock);
  }

  @Bean
  RequestPaidCancellationHandler requestPaidCancellationHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      BookingMetricsPort metrics) {
    return new RequestPaidCancellationHandler(
        repository, messaging, idGenerator, transactions, clock, metrics);
  }

  @Bean
  HandleEntitlementResultHandler handleEntitlementResultHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      BookingMetricsPort metrics) {
    return new HandleEntitlementResultHandler(
        repository, messaging, idGenerator, transactions, clock, metrics);
  }

  @Bean
  HandleOrganizerCancellationHandler handleOrganizerCancellationHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      BookingMetricsPort metrics) {
    return new HandleOrganizerCancellationHandler(
        repository, messaging, idGenerator, transactions, clock, metrics);
  }

  @Bean
  HandleRefundSettledHandler handleRefundSettledHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      BookingMetricsPort metrics) {
    return new HandleRefundSettledHandler(
        repository, messaging, idGenerator, transactions, clock, metrics);
  }

  @Bean
  SweepExpiredCheckoutsHandler sweepExpiredCheckoutsHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new SweepExpiredCheckoutsHandler(
        repository, messaging, idGenerator, transactions, clock);
  }

  @Bean
  SweepCheckInCloseExceptionsHandler sweepCheckInCloseExceptionsHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new SweepCheckInCloseExceptionsHandler(
        repository, messaging, idGenerator, transactions, clock);
  }

  @Bean
  GetBookingDetailHandler getBookingDetailHandler(BookingReadPort readPort) {
    return new GetBookingDetailHandler(readPort);
  }

  @Bean
  ListCustomerBookingsHandler listCustomerBookingsHandler(BookingReadPort readPort) {
    return new ListCustomerBookingsHandler(readPort);
  }

  @Bean(destroyMethod = "close")
  @Profile("!test")
  SqsClient bookingSqsClient(BookingInfrastructureProperties props) {
    var builder = SqsClient.builder().region(Region.of(props.effectiveAwsRegion()));
    String endpoint = props.effectiveSqsEndpoint();
    if (endpoint != null) {
      builder.endpointOverride(URI.create(endpoint));
    }
    if (props.awsAccessKey() != null
        && !props.awsAccessKey().isBlank()
        && props.awsSecretKey() != null
        && !props.awsSecretKey().isBlank()) {
      builder.credentialsProvider(
          StaticCredentialsProvider.create(
              AwsBasicCredentials.create(
                  props.awsAccessKey().trim(), props.awsSecretKey().trim())));
    }
    return builder.build();
  }

  @Bean
  @Profile("!test")
  KafkaTemplate<String, String> bookingKafkaTemplate(BookingInfrastructureProperties props) {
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
                5,
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,
                5_000,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG,
                10_000)));
  }

  @Bean
  @Profile("!test")
  BookingGrpcServer bookingGrpcServer(
      BookingInfrastructureProperties props, BookingReadPort bookingReadPort) {
    return new BookingGrpcServer(
        props.effectiveGrpcBindAddress(),
        props.effectiveGrpcPort(),
        props.effectiveGrpcInternalAuthToken(),
        bookingReadPort);
  }

  @Bean
  @Profile("!test")
  BookingMessagingRuntimeWorker bookingMessagingRuntimeWorker(
      BookingInfrastructureProperties props,
      SpringDataBookingOutboxRepository outboxRepository,
      SpringDataBookingOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataBookingKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataBookingKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataBookingInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataBookingInboxRetryStateRepository retryStateRepository,
      SpringDataBookingInboxDeadLetterRepository deadLetterRepository,
      SpringDataBookingSchedulerLeaseRepository leaseRepository,
      TransactionRunner transactions,
      MaterializeBookingHandler materializeHandler,
      ApplyPaymentOutcomeHandler paymentOutcomeHandler,
      HandleEntitlementResultHandler entitlementResultHandler,
      HandleOrganizerCancellationHandler organizerCancellationHandler,
      HandleRefundSettledHandler refundSettledHandler,
      SweepExpiredCheckoutsHandler sweepExpiredCheckoutsHandler,
      SweepCheckInCloseExceptionsHandler sweepCheckInCloseExceptionsHandler,
      BookingRepository bookingRepository,
      BookingMessagingPort bookingMessagingPort,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock) {
    return new BookingMessagingRuntimeWorker(
        props.workersEnabled(),
        props.effectiveKafkaRelayEnabled(),
        props.instanceId(),
        outboxRepository,
        sqsCursorRepository,
        kafkaOutboxRepository,
        kafkaCursorRepository,
        groupBarrierRepository,
        retryStateRepository,
        deadLetterRepository,
        leaseRepository,
        transactions,
        materializeHandler,
        paymentOutcomeHandler,
        entitlementResultHandler,
        organizerCancellationHandler,
        refundSettledHandler,
        sweepExpiredCheckoutsHandler,
        sweepCheckInCloseExceptionsHandler,
        bookingRepository,
        bookingMessagingPort,
        sqsClient,
        kafkaTemplate,
        objectMapper,
        clock,
        props.effectiveCommandsQueueName(),
        props.effectiveRepliesQueueName(),
        props.effectiveEventsTopic(),
        props.effectiveCatalogBaseUrl());
  }
}
