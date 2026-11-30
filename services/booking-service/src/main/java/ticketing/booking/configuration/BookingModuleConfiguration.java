package ticketing.booking.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.time.Clock;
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
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingOutboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingRepository;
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
      SpringDataBookingRepository bookingRepo, SpringDataCancellationIntentRepository intentRepo) {
    return new JpaBookingRepository(bookingRepo, intentRepo);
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
      SpringDataBookingOutboxRepository outboxRepo) {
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
    return SqsClient.builder()
        .endpointOverride(URI.create(props.effectiveSqsEndpoint()))
        .region(Region.of(props.effectiveAwsRegion()))
        .credentialsProvider(
            StaticCredentialsProvider.create(
                AwsBasicCredentials.create(
                    props.effectiveAwsAccessKey(), props.effectiveAwsSecretKey())))
        .build();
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
                "all")));
  }

  @Bean
  @Profile("!test")
  BookingGrpcServer bookingGrpcServer(
      BookingInfrastructureProperties props,
      GetBookingDetailHandler getBookingDetailHandler,
      ListCustomerBookingsHandler listCustomerBookingsHandler,
      ObjectMapper objectMapper) {
    return new BookingGrpcServer(
        props.effectiveGrpcPort(),
        getBookingDetailHandler,
        listCustomerBookingsHandler,
        objectMapper);
  }

  @Bean
  @Profile("!test")
  BookingMessagingRuntimeWorker bookingMessagingRuntimeWorker(
      BookingInfrastructureProperties props,
      SpringDataBookingOutboxRepository outboxRepository,
      TransactionRunner transactions,
      MaterializeBookingHandler materializeHandler,
      ApplyPaymentOutcomeHandler paymentOutcomeHandler,
      HandleEntitlementResultHandler entitlementResultHandler,
      HandleOrganizerCancellationHandler organizerCancellationHandler,
      HandleRefundSettledHandler refundSettledHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper) {
    return new BookingMessagingRuntimeWorker(
        props.workersEnabled(),
        outboxRepository,
        transactions,
        materializeHandler,
        paymentOutcomeHandler,
        entitlementResultHandler,
        organizerCancellationHandler,
        refundSettledHandler,
        sqsClient,
        kafkaTemplate,
        objectMapper,
        props.effectiveCommandsQueueName(),
        props.effectiveRepliesQueueName(),
        props.effectiveEventsTopic());
  }
}
