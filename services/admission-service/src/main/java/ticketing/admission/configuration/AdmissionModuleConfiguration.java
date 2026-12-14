package ticketing.admission.configuration;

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
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.SqsClientBuilder;
import ticketing.admission.modules.waitingroom.application.commands.bindgrant.BindGrantHandler;
import ticketing.admission.modules.waitingroom.application.commands.closewaitingroom.CloseWaitingRoomHandler;
import ticketing.admission.modules.waitingroom.application.commands.expiregrants.ExpireGrantsHandler;
import ticketing.admission.modules.waitingroom.application.commands.freezecohort.FreezeCohortHandler;
import ticketing.admission.modules.waitingroom.application.commands.issuegrants.IssueGrantsHandler;
import ticketing.admission.modules.waitingroom.application.commands.joinqueue.JoinQueueHandler;
import ticketing.admission.modules.waitingroom.application.commands.openwaitingroom.OpenWaitingRoomHandler;
import ticketing.admission.modules.waitingroom.application.ports.outbound.AdmissionIdGenerator;
import ticketing.admission.modules.waitingroom.application.ports.outbound.AdmissionMetricsPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.CohortRankerPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.GrantEvidenceSignerPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.InventoryBindingGatewayPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomReadPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.application.queries.getmyqueuestatus.GetMyQueueStatusHandler;
import ticketing.admission.modules.waitingroom.application.queries.getpublicsnapshot.GetPublicSnapshotHandler;
import ticketing.admission.modules.waitingroom.domain.policies.AdaptiveCapacityPolicy;
import ticketing.admission.modules.waitingroom.infrastructure.crypto.EcdsaGrantEvidenceSigner;
import ticketing.admission.modules.waitingroom.infrastructure.crypto.HmacCohortRanker;
import ticketing.admission.modules.waitingroom.infrastructure.crypto.UuidAdmissionIdGenerator;
import ticketing.admission.modules.waitingroom.infrastructure.gateway.GrpcInventoryBindingGateway;
import ticketing.admission.modules.waitingroom.infrastructure.grpc.AdmissionGrpcServer;
import ticketing.admission.modules.waitingroom.infrastructure.observability.MicrometerAdmissionMetricsAdapter;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.JpaWaitingRoomReadDao;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.JpaWaitingRoomRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionGrantRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxDeadLetterRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxGroupBarrierRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxRetryStateRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionKafkaOutboxCursorRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionKafkaOutboxRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataGrantBindingRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataQueueEntryRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataSchedulerLeaseRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataWaitingRoomRepository;
import ticketing.admission.modules.waitingroom.infrastructure.redis.RedisAdmissionAcceleratedReadPort;
import ticketing.admission.modules.waitingroom.infrastructure.workers.AdmissionIdentityRevocationWorker;
import ticketing.admission.modules.waitingroom.infrastructure.workers.AdmissionRuntimeWorkers;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

@Configuration
public class AdmissionModuleConfiguration {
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
  IdentityRevocationTracker identityRevocationTracker(ObjectMapper objectMapper) {
    return new IdentityRevocationTracker(objectMapper);
  }

  @Bean
  BearerTokenFilter bearerTokenFilter(
      RsaJwtVerifier jwtVerifier, IdentityRevocationTracker revocationTracker, Clock clock) {
    return new BearerTokenFilter(jwtVerifier, revocationTracker, clock);
  }

  @Bean
  @Profile("!test")
  AdmissionIdentityRevocationWorker admissionIdentityRevocationWorker(
      AdmissionInfrastructureProperties props,
      IdentityRevocationTracker revocationTracker,
      Clock clock) {
    return new AdmissionIdentityRevocationWorker(
        props.workersEnabled(),
        props.kafkaBootstrapServers(),
        props.instanceId(),
        revocationTracker::applyEventJson,
        clock);
  }

  @Bean
  AdmissionIdGenerator admissionIdGenerator() {
    return new UuidAdmissionIdGenerator();
  }

  @Bean
  CohortRankerPort cohortRankerPort() {
    return new HmacCohortRanker();
  }

  @Bean
  GrantEvidenceSignerPort grantEvidenceSignerPort(
      AdmissionInfrastructureProperties props, Environment environment) {
    boolean allowEphemeral =
        props.allowEphemeralSigningKey() || environment.acceptsProfiles(Profiles.of("test"));
    return new EcdsaGrantEvidenceSigner(
        props.signingKeyId(),
        props.signingPrivateKeyPem(),
        props.signingPublicKeyPem(),
        props.effectiveVerificationPublicKeysPem(),
        allowEphemeral);
  }

  @Bean
  AdaptiveCapacityPolicy adaptiveCapacityPolicy() {
    return new AdaptiveCapacityPolicy(10, 2, 200, 500, 15, 250, 5);
  }

  @Bean
  AdmissionMetricsPort admissionMetricsPort(MeterRegistry meterRegistry, Clock clock) {
    return new MicrometerAdmissionMetricsAdapter(meterRegistry, clock);
  }

  @Bean
  WaitingRoomRepository waitingRoomRepository(
      SpringDataWaitingRoomRepository roomRepository,
      SpringDataQueueEntryRepository entryRepository,
      SpringDataAdmissionGrantRepository grantRepository,
      SpringDataGrantBindingRepository bindingRepository,
      SpringDataAdmissionKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataAdmissionKafkaOutboxCursorRepository kafkaCursorRepository,
      AdaptiveCapacityPolicy capacityPolicy,
      AdmissionInfrastructureProperties props,
      Clock clock,
      MeterRegistry meterRegistry) {
    Gauge.builder(
            "ticketing_admission_aimd_budget",
            capacityPolicy,
            AdaptiveCapacityPolicy::currentBatchSize)
        .register(meterRegistry);
    Gauge.builder(
            "ticketing_admission_outstanding_permits",
            grantRepository,
            repo -> repo.countByStatusAndExpiresAtAfter("ISSUED", clock.instant()))
        .register(meterRegistry);
    Gauge.builder(
            "ticketing_outbox_oldest_unpublished_seconds",
            kafkaOutboxRepository,
            repo -> {
              if (!props.effectiveKafkaRelayEnabled()) {
                return 0.0;
              }
              Instant oldest = repo.findOldestUnpublishedOccurredAt();
              if (oldest == null) {
                return 0.0;
              }
              return Math.max(0.0, Duration.between(oldest, clock.instant()).toSeconds());
            })
        .register(meterRegistry);
    return new JpaWaitingRoomRepository(
        roomRepository,
        entryRepository,
        grantRepository,
        bindingRepository,
        kafkaOutboxRepository,
        kafkaCursorRepository);
  }

  // --- Production / Local Infrastructure Adapters (@Profile("!test")) ---

  @Bean
  @Profile("!test")
  InventoryBindingGatewayPort grpcInventoryBindingGateway(AdmissionInfrastructureProperties props) {
    return new GrpcInventoryBindingGateway(
        props.inventoryGrpcHost(),
        props.effectiveInventoryGrpcPort(),
        props.effectiveGrpcInternalAuthToken());
  }

  @Bean
  @Profile("!test")
  RedisAdmissionAcceleratedReadPort redisAdmissionAcceleratedReadPort(
      SpringDataWaitingRoomRepository roomRepository,
      SpringDataQueueEntryRepository entryRepository,
      SpringDataAdmissionGrantRepository grantRepository,
      SpringDataGrantBindingRepository bindingRepository,
      AdmissionInfrastructureProperties props,
      ObjectMapper objectMapper) {
    JpaWaitingRoomReadDao dao =
        new JpaWaitingRoomReadDao(
            roomRepository, entryRepository, grantRepository, bindingRepository);
    return new RedisAdmissionAcceleratedReadPort(
        dao,
        props.redisHost(),
        props.effectiveRedisPort(),
        props.redisUsername(),
        props.redisPassword(),
        objectMapper);
  }

  @Bean(destroyMethod = "close")
  @Profile("!test")
  SqsClient admissionSqsClient(AdmissionInfrastructureProperties props) {
    SqsClientBuilder builder = SqsClient.builder().region(Region.of(props.effectiveAwsRegion()));
    if (props.sqsEndpoint() != null && !props.sqsEndpoint().isBlank()) {
      builder.endpointOverride(URI.create(props.sqsEndpoint().trim()));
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
  KafkaTemplate<String, String> admissionKafkaTemplate(AdmissionInfrastructureProperties props) {
    Map<String, Object> config = new LinkedHashMap<>();
    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.kafkaBootstrapServers());
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    config.put(ProducerConfig.RETRIES_CONFIG, 5);
    config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
    config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10_000);
    return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config));
  }

  @Bean
  @Profile("!test")
  AdmissionGrpcServer admissionGrpcServer(
      AdmissionInfrastructureProperties props, WaitingRoomReadPort readPort, Clock clock) {
    return new AdmissionGrpcServer(
        props.effectiveGrpcBindAddress(),
        props.effectiveGrpcPort(),
        props.effectiveGrpcInternalAuthToken(),
        readPort,
        clock);
  }

  @Bean
  @Profile("!test")
  AdmissionRuntimeWorkers admissionRuntimeWorkers(
      AdmissionInfrastructureProperties props,
      OpenWaitingRoomHandler openWaitingRoomHandler,
      FreezeCohortHandler freezeCohortHandler,
      IssueGrantsHandler issueGrantsHandler,
      CloseWaitingRoomHandler closeWaitingRoomHandler,
      ExpireGrantsHandler expireGrantsHandler,
      WaitingRoomRepository waitingRoomRepository,
      InventoryBindingGatewayPort inventoryGateway,
      SpringDataAdmissionKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataAdmissionKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataSchedulerLeaseRepository leaseRepository,
      SpringDataAdmissionInboxRepository inboxRepository,
      SpringDataAdmissionInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataAdmissionInboxRetryStateRepository retryStateRepository,
      SpringDataAdmissionInboxDeadLetterRepository deadLetterRepository,
      TransactionRunner transactions,
      RedisAdmissionAcceleratedReadPort redisReadPort,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock) {
    return new AdmissionRuntimeWorkers(
        props.workersEnabled(),
        props.effectiveKafkaRelayEnabled(),
        props.instanceId(),
        openWaitingRoomHandler,
        freezeCohortHandler,
        issueGrantsHandler,
        closeWaitingRoomHandler,
        expireGrantsHandler,
        waitingRoomRepository,
        inventoryGateway,
        kafkaOutboxRepository,
        kafkaCursorRepository,
        leaseRepository,
        inboxRepository,
        groupBarrierRepository,
        retryStateRepository,
        deadLetterRepository,
        transactions,
        redisReadPort,
        sqsClient,
        kafkaTemplate,
        objectMapper,
        clock,
        props.commandsQueueName(),
        props.catalogRepliesQueueName(),
        props.campaignRepliesQueueName(),
        props.eventsTopic());
  }

  // --- Application Use Case Handlers ---

  @Bean
  OpenWaitingRoomHandler openWaitingRoomHandler(
      WaitingRoomRepository repository, TransactionRunner transactions, Clock clock) {
    return new OpenWaitingRoomHandler(repository, transactions, clock);
  }

  @Bean
  JoinQueueHandler joinQueueHandler(
      WaitingRoomRepository repository,
      AdmissionIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new JoinQueueHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  FreezeCohortHandler freezeCohortHandler(
      WaitingRoomRepository repository,
      CohortRankerPort ranker,
      TransactionRunner transactions,
      Clock clock) {
    return new FreezeCohortHandler(repository, ranker, transactions, clock);
  }

  @Bean
  IssueGrantsHandler issueGrantsHandler(
      WaitingRoomRepository repository,
      AdmissionIdGenerator idGenerator,
      AdaptiveCapacityPolicy capacityPolicy,
      TransactionRunner transactions,
      Clock clock,
      AdmissionMetricsPort metrics) {
    return new IssueGrantsHandler(
        repository, idGenerator, capacityPolicy, transactions, clock, metrics);
  }

  @Bean
  CloseWaitingRoomHandler closeWaitingRoomHandler(
      WaitingRoomRepository repository, TransactionRunner transactions, Clock clock) {
    return new CloseWaitingRoomHandler(repository, transactions, clock);
  }

  @Bean
  ExpireGrantsHandler expireGrantsHandler(
      WaitingRoomRepository repository, TransactionRunner transactions, Clock clock) {
    return new ExpireGrantsHandler(repository, transactions, clock);
  }

  @Bean
  BindGrantHandler bindGrantHandler(
      WaitingRoomRepository repository,
      AdmissionIdGenerator idGenerator,
      InventoryBindingGatewayPort inventoryGateway,
      GrantEvidenceSignerPort evidenceSigner,
      TransactionRunner transactions,
      Clock clock) {
    return new BindGrantHandler(
        repository, idGenerator, inventoryGateway, evidenceSigner, transactions, clock);
  }

  @Bean
  GetPublicSnapshotHandler getPublicSnapshotHandler(WaitingRoomReadPort readPort, Clock clock) {
    return new GetPublicSnapshotHandler(readPort, clock);
  }

  @Bean
  GetMyQueueStatusHandler getMyQueueStatusHandler(WaitingRoomReadPort readPort, Clock clock) {
    return new GetMyQueueStatusHandler(readPort, clock);
  }
}
