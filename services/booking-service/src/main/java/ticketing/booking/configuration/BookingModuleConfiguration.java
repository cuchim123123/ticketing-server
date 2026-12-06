package ticketing.booking.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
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
import ticketing.booking.modules.booking.application.ports.outbound.BookingReadPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.application.queries.getbookingdetail.GetBookingDetailHandler;
import ticketing.booking.modules.booking.application.queries.listcustomerbookings.ListCustomerBookingsHandler;
import ticketing.booking.modules.booking.infrastructure.grpc.BookingGrpcServer;
import ticketing.booking.modules.booking.infrastructure.messaging.BookingMessagingRuntimeWorker;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.JpaBookingMessagingAdapter;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.JpaBookingReadDao;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.JpaBookingRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingLineRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingOutboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingSchedulerLeaseRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingTimelineRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataCancellationIntentRepository;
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
  BookingMessagingPort bookingMessagingPort(
      SpringDataBookingInboxRepository inboxRepo,
      SpringDataBookingTimelineRepository timelineRepo,
      SpringDataBookingOutboxRepository outboxRepo,
      Clock clock,
      MeterRegistry meterRegistry) {
    Counter.builder("ticketing_booking_transitions")
        .tag("status", "CONFIRMED")
        .register(meterRegistry);
    Counter.builder("ticketing_booking_transitions")
        .tag("status", "CANCELLED")
        .register(meterRegistry);
    Gauge.builder(
            "ticketing_outbox_oldest_unpublished_seconds",
            outboxRepo,
            repo -> {
              var pending = repo.findTop25ByStatusOrderByOccurredAtAsc("PENDING");
              if (pending.isEmpty()) {
                return 0.0;
              }
              return Math.max(
                  0.0,
                  Duration.between(pending.getFirst().getOccurredAt(), clock.instant())
                      .toSeconds());
            })
        .register(meterRegistry);
    return new JpaBookingMessagingAdapter(inboxRepo, timelineRepo, outboxRepo);
  }

  @Bean
  MaterializeBookingHandler materializeBookingHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new MaterializeBookingHandler(repository, messaging, idGenerator, transactions, clock);
  }

  @Bean
  StartCheckoutHandler startCheckoutHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new StartCheckoutHandler(repository, messaging, idGenerator, transactions, clock);
  }

  @Bean
  ApplyPaymentOutcomeHandler applyPaymentOutcomeHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new ApplyPaymentOutcomeHandler(repository, messaging, idGenerator, transactions, clock);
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
      Clock clock) {
    return new RequestPaidCancellationHandler(
        repository, messaging, idGenerator, transactions, clock);
  }

  @Bean
  HandleEntitlementResultHandler handleEntitlementResultHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new HandleEntitlementResultHandler(
        repository, messaging, idGenerator, transactions, clock);
  }

  @Bean
  HandleOrganizerCancellationHandler handleOrganizerCancellationHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new HandleOrganizerCancellationHandler(
        repository, messaging, idGenerator, transactions, clock);
  }

  @Bean
  HandleRefundSettledHandler handleRefundSettledHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new HandleRefundSettledHandler(repository, messaging, idGenerator, transactions, clock);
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
      SpringDataBookingSchedulerLeaseRepository leaseRepository,
      TransactionRunner transactions,
      MaterializeBookingHandler materializeHandler,
      ApplyPaymentOutcomeHandler paymentOutcomeHandler,
      HandleEntitlementResultHandler entitlementResultHandler,
      HandleOrganizerCancellationHandler organizerCancellationHandler,
      HandleRefundSettledHandler refundSettledHandler,
      SweepExpiredCheckoutsHandler sweepExpiredCheckoutsHandler,
      SweepCheckInCloseExceptionsHandler sweepCheckInCloseExceptionsHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock) {
    return new BookingMessagingRuntimeWorker(
        props.workersEnabled(),
        props.effectiveKafkaRelayEnabled(),
        props.instanceId(),
        outboxRepository,
        leaseRepository,
        transactions,
        materializeHandler,
        paymentOutcomeHandler,
        entitlementResultHandler,
        organizerCancellationHandler,
        refundSettledHandler,
        sweepExpiredCheckoutsHandler,
        sweepCheckInCloseExceptionsHandler,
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
