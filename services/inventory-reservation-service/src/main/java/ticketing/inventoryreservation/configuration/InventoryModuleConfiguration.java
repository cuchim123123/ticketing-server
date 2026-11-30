package ticketing.inventoryreservation.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClientBuilder;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.SqsClientBuilder;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.queries.getreservationoperation.GetReservationOperationHandler;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.UuidInventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.AwsDynamoDbInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.grpc.InventoryGrpcServer;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisClusterLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaScriptRegistry;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.AwsSqsFifoHandoffQueueAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.InMemoryFifoHandoffQueue;
import ticketing.inventoryreservation.modules.inventory.infrastructure.workers.InventoryRuntimeWorkers;

@Configuration
public class InventoryModuleConfiguration {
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
  BearerAuthFilter bearerAuthFilter(RsaJwtVerifier jwtVerifier, Clock clock) {
    return new BearerAuthFilter(jwtVerifier, clock);
  }

  @Bean
  HashPort hashPort() {
    return new Sha256HashAdapter();
  }

  @Bean
  InventoryIdGenerator inventoryIdGenerator() {
    return new UuidInventoryIdGenerator();
  }

  @Bean
  RedisLuaScriptRegistry redisLuaScriptRegistry() {
    return new RedisLuaScriptRegistry();
  }

  // --- Production / Local Infrastructure Adapters (active in all non-test runtime profiles) ---

  @Bean
  @Profile("!test")
  SqsClient sqsClient(InventoryInfrastructureProperties props) {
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
  DynamoDbClient dynamoDbClient(InventoryInfrastructureProperties props) {
    DynamoDbClientBuilder builder =
        DynamoDbClient.builder()
            .region(Region.of(props.awsRegion()))
            .credentialsProvider(
                StaticCredentialsProvider.create(
                    AwsBasicCredentials.create(props.awsAccessKey(), props.awsSecretKey())));
    if (props.dynamodbEndpoint() != null && !props.dynamodbEndpoint().isBlank()) {
      builder.endpointOverride(URI.create(props.dynamodbEndpoint()));
    }
    return builder.build();
  }

  @Bean
  @Profile("!test")
  KafkaTemplate<String, String> inventoryKafkaTemplate(InventoryInfrastructureProperties props) {
    Map<String, Object> config = new LinkedHashMap<>();
    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.kafkaBootstrapServers());
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config));
  }

  @Bean
  @Profile("!test")
  InventoryLaneEnginePort redisClusterLuaLaneEngine(
      InventoryInfrastructureProperties props,
      RedisLuaScriptRegistry scriptRegistry,
      HashPort hashPort,
      ObjectMapper objectMapper) {
    return new RedisClusterLuaLaneEngine(
        props.redisClusterNodes(),
        props.redisUsername(),
        props.redisPassword(),
        props.redisHostOverride(),
        scriptRegistry,
        hashPort,
        objectMapper);
  }

  @Bean
  @Profile("!test")
  FifoHandoffQueuePort awsSqsFifoHandoffQueueAdapter(
      SqsClient sqsClient, InventoryInfrastructureProperties props, ObjectMapper objectMapper) {
    return new AwsSqsFifoHandoffQueueAdapter(sqsClient, props.persistenceQueueName(), objectMapper);
  }

  @Bean
  @Profile("!test")
  AwsDynamoDbInventoryJournalStore awsDynamoDbInventoryJournalStore(
      DynamoDbClient dynamoDbClient, ObjectMapper objectMapper) {
    return new AwsDynamoDbInventoryJournalStore(dynamoDbClient, objectMapper);
  }

  @Bean
  @Profile("!test")
  InventoryGrpcServer inventoryGrpcServer(
      InventoryInfrastructureProperties props,
      ManageGrantBindingHandler manageGrantBindingHandler,
      GetPerformanceInventoryHandler performanceInventoryHandler,
      GetReservationOperationHandler reservationOperationHandler,
      InventoryJournalStorePort journalStore,
      ObjectMapper objectMapper) {
    return new InventoryGrpcServer(
        props.effectiveGrpcPort(),
        manageGrantBindingHandler,
        performanceInventoryHandler,
        reservationOperationHandler,
        journalStore,
        objectMapper);
  }

  @Bean
  @Profile("!test")
  InventoryRuntimeWorkers inventoryRuntimeWorkers(
      InventoryInfrastructureProperties props,
      ProcessHandoffHandler processHandoffHandler,
      InitializeInventoryHandler initializeInventoryHandler,
      ConfigurePolicyHandler configurePolicyHandler,
      CommitReservationHandler commitReservationHandler,
      FinalizeGuardHandler finalizeGuardHandler,
      ReleaseReservationHandler releaseReservationHandler,
      RestoreOrRetireHandler restoreOrRetireHandler,
      InventoryLaneEnginePort laneEngine,
      AwsDynamoDbInventoryJournalStore dynamoJournalStore,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper) {
    return new InventoryRuntimeWorkers(
        props.workersEnabled(),
        processHandoffHandler,
        initializeInventoryHandler,
        configurePolicyHandler,
        commitReservationHandler,
        finalizeGuardHandler,
        releaseReservationHandler,
        restoreOrRetireHandler,
        laneEngine,
        dynamoJournalStore,
        sqsClient,
        kafkaTemplate,
        objectMapper,
        props.commandsQueueName(),
        props.bookingCommandsQueueName(),
        props.catalogRepliesQueueName(),
        props.campaignRepliesQueueName(),
        props.eventsTopic(),
        props.effectiveInstanceId(),
        props.effectiveLeaseSeconds());
  }

  // --- Isolated Test-Only In-Memory Adapters (STRICTLY @Profile("test")) ---

  @Bean
  @Profile("test")
  InventoryLaneEnginePort testInMemoryLaneEngine(HashPort hashPort) {
    return new InMemoryLuaLaneEngine(hashPort);
  }

  @Bean
  @Profile("test")
  FifoHandoffQueuePort testInMemoryFifoQueue() {
    return new InMemoryFifoHandoffQueue();
  }

  @Bean
  @Profile("test")
  InventoryJournalStorePort testInMemoryJournalStore() {
    return new InMemoryInventoryJournalStore();
  }

  // --- Application Use Case Handlers ---

  @Bean
  InitializeInventoryHandler initializeInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      InventoryInfrastructureProperties props,
      Clock clock) {
    return new InitializeInventoryHandler(
        laneEngine,
        fifoQueue,
        journalStore,
        props.effectiveInstanceId(),
        props.effectiveLeaseSeconds(),
        clock);
  }

  @Bean
  ConfigurePolicyHandler configurePolicyHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new ConfigurePolicyHandler(laneEngine, fifoQueue, journalStore, clock);
  }

  @Bean
  ReserveInventoryHandler reserveInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      HashPort hashPort,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    return new ReserveInventoryHandler(
        laneEngine, fifoQueue, journalStore, hashPort, idGenerator, clock);
  }

  @Bean
  CommitReservationHandler commitReservationHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new CommitReservationHandler(laneEngine, fifoQueue, journalStore, clock);
  }

  @Bean
  ReleaseReservationHandler releaseReservationHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new ReleaseReservationHandler(laneEngine, fifoQueue, journalStore, clock);
  }

  @Bean
  FinalizeGuardHandler finalizeGuardHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new FinalizeGuardHandler(laneEngine, fifoQueue, journalStore, clock);
  }

  @Bean
  RestoreOrRetireHandler restoreOrRetireHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new RestoreOrRetireHandler(laneEngine, fifoQueue, journalStore, clock);
  }

  @Bean
  ExecuteEscrowTransferHandler executeEscrowTransferHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    return new ExecuteEscrowTransferHandler(laneEngine, fifoQueue, journalStore, clock);
  }

  @Bean
  ManageGrantBindingHandler manageGrantBindingHandler(
      InventoryLaneEnginePort laneEngine, InventoryJournalStorePort journalStore, Clock clock) {
    return new ManageGrantBindingHandler(laneEngine, journalStore, clock);
  }

  @Bean
  ProcessHandoffHandler processHandoffHandler(
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      InventoryLaneEnginePort laneEngine,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    return new ProcessHandoffHandler(fifoQueue, journalStore, laneEngine, idGenerator, clock);
  }

  @Bean
  RecoverLaneHandler recoverLaneHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      ProcessHandoffHandler processHandoffHandler,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    return new RecoverLaneHandler(
        laneEngine, fifoQueue, journalStore, processHandoffHandler, idGenerator, clock);
  }

  @Bean
  GetReservationOperationHandler getReservationOperationHandler(
      InventoryJournalStorePort journalStore, InventoryLaneEnginePort laneEngine) {
    return new GetReservationOperationHandler(journalStore, laneEngine);
  }

  @Bean
  GetPerformanceInventoryHandler getPerformanceInventoryHandler(
      InventoryLaneEnginePort laneEngine, InventoryJournalStorePort journalStore, Clock clock) {
    return new GetPerformanceInventoryHandler(laneEngine, journalStore, clock);
  }
}
