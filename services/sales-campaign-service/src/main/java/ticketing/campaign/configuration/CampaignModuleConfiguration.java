package ticketing.campaign.configuration;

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
import org.springframework.beans.factory.ObjectProvider;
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
import ticketing.campaign.modules.campaign.application.commands.activatecampaign.ActivateCampaignHandler;
import ticketing.campaign.modules.campaign.application.commands.adjustofferallocation.AdjustOfferAllocationHandler;
import ticketing.campaign.modules.campaign.application.commands.amendcampaigndraft.AmendCampaignDraftHandler;
import ticketing.campaign.modules.campaign.application.commands.amendcampaignofferdraft.AmendCampaignOfferDraftHandler;
import ticketing.campaign.modules.campaign.application.commands.closecampaign.CloseCampaignHandler;
import ticketing.campaign.modules.campaign.application.commands.completecampaignactivation.CompleteCampaignActivationHandler;
import ticketing.campaign.modules.campaign.application.commands.configurecampaignoffer.ConfigureCampaignOfferHandler;
import ticketing.campaign.modules.campaign.application.commands.createcampaign.CreateCampaignHandler;
import ticketing.campaign.modules.campaign.application.commands.deactivateperformanceoffers.DeactivatePerformanceOffersHandler;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignIdGenerator;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignLifecyclePort;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignReadPort;
import ticketing.campaign.modules.campaign.application.ports.outbound.CatalogPolicyLookupPort;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.application.queries.getcampaign.GetCampaignHandler;
import ticketing.campaign.modules.campaign.application.queries.listcampaignoffers.ListCampaignOffersHandler;
import ticketing.campaign.modules.campaign.application.queries.listeventcampaigns.ListEventCampaignsHandler;
import ticketing.campaign.modules.campaign.infrastructure.grpc.CampaignGrpcServer;
import ticketing.campaign.modules.campaign.infrastructure.grpc.GrpcCatalogReferenceClient;
import ticketing.campaign.modules.campaign.infrastructure.messaging.CampaignMessagingRuntimeWorker;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignUuidGenerator;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.JpaCampaignLifecycleAdapter;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.JpaCampaignReadDao;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.JpaSalesCampaignRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignBarrierRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxDeadLetterRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxGroupBarrierRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxRetryStateRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignKafkaOutboxCursorRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignKafkaOutboxRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOfferRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOutboxGroupCursorRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOutboxRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignRevisionRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignSchedulerLeaseRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataSalesCampaignRepository;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

@Configuration
public class CampaignModuleConfiguration {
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
  SalesCampaignRepository salesCampaignRepository(
      SpringDataSalesCampaignRepository campaignRepository,
      SpringDataCampaignOfferRepository offerRepository,
      SpringDataCampaignRevisionRepository revisionRepository,
      ObjectMapper objectMapper) {
    return new JpaSalesCampaignRepository(
        campaignRepository, offerRepository, revisionRepository, objectMapper);
  }

  @Bean
  CampaignReadPort campaignReadPort(
      SpringDataSalesCampaignRepository campaignRepository,
      SpringDataCampaignOfferRepository offerRepository) {
    return new JpaCampaignReadDao(campaignRepository, offerRepository);
  }

  @Bean
  CampaignIdGenerator campaignIdGenerator() {
    return new CampaignUuidGenerator();
  }

  @Bean
  CreateCampaignHandler createCampaignHandler(
      SalesCampaignRepository repository,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new CreateCampaignHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  AmendCampaignDraftHandler amendCampaignDraftHandler(
      SalesCampaignRepository repository, TransactionRunner transactions, Clock clock) {
    return new AmendCampaignDraftHandler(repository, transactions, clock);
  }

  @Bean
  ConfigureCampaignOfferHandler configureCampaignOfferHandler(
      SalesCampaignRepository repository,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new ConfigureCampaignOfferHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  AmendCampaignOfferDraftHandler amendCampaignOfferDraftHandler(
      SalesCampaignRepository repository, TransactionRunner transactions, Clock clock) {
    return new AmendCampaignOfferDraftHandler(repository, transactions, clock);
  }

  @Bean
  GetCampaignHandler getCampaignHandler(CampaignReadPort readPort) {
    return new GetCampaignHandler(readPort);
  }

  @Bean
  ListEventCampaignsHandler listEventCampaignsHandler(CampaignReadPort readPort) {
    return new ListEventCampaignsHandler(readPort);
  }

  @Bean
  ListCampaignOffersHandler listCampaignOffersHandler(CampaignReadPort readPort) {
    return new ListCampaignOffersHandler(readPort);
  }

  @Bean
  CampaignLifecyclePort campaignLifecyclePort(
      SpringDataCampaignOutboxRepository outboxRepository,
      SpringDataCampaignOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataCampaignKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataCampaignKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataCampaignInboxRepository inboxRepository,
      SpringDataCampaignBarrierRepository barrierRepository,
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
    return new JpaCampaignLifecycleAdapter(
        outboxRepository,
        sqsCursorRepository,
        kafkaOutboxRepository,
        kafkaCursorRepository,
        inboxRepository,
        barrierRepository);
  }

  @Bean
  ActivateCampaignHandler activateCampaignHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      ObjectProvider<CatalogPolicyLookupPort> catalogPolicyLookupProvider,
      Clock clock) {
    return new ActivateCampaignHandler(
        repository,
        lifecyclePort,
        idGenerator,
        transactions,
        catalogPolicyLookupProvider.getIfAvailable(),
        clock);
  }

  @Bean
  CompleteCampaignActivationHandler completeCampaignActivationHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new CompleteCampaignActivationHandler(
        repository, lifecyclePort, idGenerator, transactions, clock);
  }

  @Bean
  CloseCampaignHandler closeCampaignHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new CloseCampaignHandler(repository, lifecyclePort, idGenerator, transactions, clock);
  }

  @Bean
  DeactivatePerformanceOffersHandler deactivatePerformanceOffersHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new DeactivatePerformanceOffersHandler(
        repository, lifecyclePort, idGenerator, transactions, clock);
  }

  @Bean
  AdjustOfferAllocationHandler adjustOfferAllocationHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      ObjectProvider<CatalogPolicyLookupPort> catalogPolicyLookupProvider,
      Clock clock) {
    return new AdjustOfferAllocationHandler(
        repository,
        lifecyclePort,
        idGenerator,
        transactions,
        catalogPolicyLookupProvider.getIfAvailable(),
        clock);
  }

  @Bean(destroyMethod = "close")
  @Profile("!test")
  SqsClient campaignSqsClient(CampaignInfrastructureProperties props) {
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
  KafkaTemplate<String, String> campaignKafkaTemplate(CampaignInfrastructureProperties props) {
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
  GrpcCatalogReferenceClient grpcCatalogReferenceClient(CampaignInfrastructureProperties props) {
    return new GrpcCatalogReferenceClient(
        props.effectiveCatalogGrpcHost(),
        props.effectiveCatalogGrpcPort(),
        props.effectiveGrpcInternalAuthToken());
  }

  @Bean
  @Profile("!test")
  CampaignGrpcServer campaignGrpcServer(
      CampaignInfrastructureProperties props, CampaignReadPort campaignReadPort) {
    return new CampaignGrpcServer(
        props.effectiveGrpcBindAddress(),
        props.effectiveGrpcPort(),
        props.effectiveGrpcInternalAuthToken(),
        campaignReadPort);
  }

  @Bean
  @Profile("!test")
  CampaignMessagingRuntimeWorker campaignMessagingRuntimeWorker(
      CampaignInfrastructureProperties props,
      SpringDataCampaignOutboxRepository outboxRepository,
      SpringDataCampaignOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataCampaignKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataCampaignKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataCampaignInboxRepository inboxRepository,
      SpringDataCampaignInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataCampaignInboxRetryStateRepository retryStateRepository,
      SpringDataCampaignInboxDeadLetterRepository deadLetterRepository,
      SpringDataCampaignSchedulerLeaseRepository leaseRepository,
      SpringDataSalesCampaignRepository campaignRepository,
      SpringDataCampaignOfferRepository offerRepository,
      TransactionRunner transactions,
      CompleteCampaignActivationHandler completeActivationHandler,
      CloseCampaignHandler closeCampaignHandler,
      DeactivatePerformanceOffersHandler deactivatePerformanceOffersHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock) {
    return new CampaignMessagingRuntimeWorker(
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
        leaseRepository,
        campaignRepository,
        offerRepository,
        transactions,
        completeActivationHandler,
        closeCampaignHandler,
        deactivatePerformanceOffersHandler,
        sqsClient,
        kafkaTemplate,
        objectMapper,
        clock,
        props.effectiveCommandsQueueName(),
        props.effectiveRepliesQueueName(),
        props.effectiveCatalogRepliesQueueName(),
        props.effectiveEventsTopic());
  }
}
