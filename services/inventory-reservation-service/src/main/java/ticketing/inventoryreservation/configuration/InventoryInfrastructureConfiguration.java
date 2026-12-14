package ticketing.inventoryreservation.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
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
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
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
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.PeerLaneGatewayPort;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.AwsDynamoDbInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbJournalTransactionApplier;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbLeaseStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbOutboxStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbRecoveryStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.S3CertifiedSnapshotBlobStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.grpc.InventoryGrpcServer;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisClusterConnectionManager;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisClusterLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLaneCodec;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLaneRebuilder;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaScriptExecutor;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaScriptRegistry;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.AwsSqsFifoHandoffQueueAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.workers.InventoryIdentityRevocationWorker;
import ticketing.inventoryreservation.modules.inventory.infrastructure.workers.InventoryRuntimeWorkers;

/**
 * Production and local-runtime infrastructure adapter beans (Redis Cluster, DynamoDB, SQS, Kafka,
 * gRPC, workers).
 */
@Configuration
@Profile("!test")
public class InventoryInfrastructureConfiguration {
  @Bean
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
  KafkaTemplate<String, String> inventoryKafkaTemplate(InventoryInfrastructureProperties props) {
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
  RedisClusterConnectionManager redisClusterConnectionManager(
      InventoryInfrastructureProperties props) {
    return new RedisClusterConnectionManager(
        props.redisClusterNodes(),
        props.redisUsername(),
        props.redisPassword(),
        props.redisHostOverride());
  }

  @Bean
  RedisLuaScriptExecutor redisLuaScriptExecutor(
      RedisClusterConnectionManager connectionManager,
      RedisLuaScriptRegistry scriptRegistry,
      HashPort hashPort) {
    RedisLuaScriptExecutor executor =
        new RedisLuaScriptExecutor(connectionManager, scriptRegistry, hashPort);
    executor.preloadAllPrimaries();
    return executor;
  }

  @Bean
  RedisLaneCodec redisLaneCodec(ObjectMapper objectMapper) {
    return new RedisLaneCodec(objectMapper);
  }

  @Bean
  RedisLaneRebuilder redisLaneRebuilder(
      RedisClusterConnectionManager connectionManager, RedisLaneCodec codec) {
    return new RedisLaneRebuilder(connectionManager, codec);
  }

  @Bean
  InventoryLaneEnginePort redisClusterLuaLaneEngine(
      RedisClusterConnectionManager connectionManager,
      RedisLuaScriptExecutor scriptExecutor,
      RedisLaneCodec codec,
      RedisLaneRebuilder rebuilder,
      HashPort hashPort) {
    return new RedisClusterLuaLaneEngine(
        connectionManager, scriptExecutor, codec, rebuilder, hashPort);
  }

  @Bean
  FifoHandoffQueuePort awsSqsFifoHandoffQueueAdapter(
      SqsClient sqsClient, InventoryInfrastructureProperties props, ObjectMapper objectMapper) {
    return new AwsSqsFifoHandoffQueueAdapter(sqsClient, props.persistenceQueueName(), objectMapper);
  }

  @Bean
  DynamoDbLeaseStore dynamoDbLeaseStore(DynamoDbClient dynamoDbClient, ObjectMapper objectMapper) {
    return new DynamoDbLeaseStore(dynamoDbClient, objectMapper);
  }

  @Bean
  DynamoDbJournalTransactionApplier dynamoDbJournalTransactionApplier(
      DynamoDbClient dynamoDbClient, HashPort hashPort, ObjectMapper objectMapper) {
    return new DynamoDbJournalTransactionApplier(dynamoDbClient, hashPort, objectMapper);
  }

  @Bean
  DynamoDbOutboxStore dynamoDbOutboxStore(
      DynamoDbClient dynamoDbClient, ObjectMapper objectMapper) {
    return new DynamoDbOutboxStore(dynamoDbClient, objectMapper);
  }

  @Bean
  S3Client s3Client(InventoryInfrastructureProperties props) {
    S3ClientBuilder builder =
        S3Client.builder()
            .region(Region.of(props.awsRegion()))
            .credentialsProvider(
                StaticCredentialsProvider.create(
                    AwsBasicCredentials.create(props.awsAccessKey(), props.awsSecretKey())))
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build());
    if (props.s3Endpoint() != null && !props.s3Endpoint().isBlank()) {
      builder.endpointOverride(URI.create(props.s3Endpoint()));
    }
    return builder.build();
  }

  @Bean
  S3CertifiedSnapshotBlobStore s3CertifiedSnapshotBlobStore(
      S3Client s3Client, InventoryInfrastructureProperties props) {
    return new S3CertifiedSnapshotBlobStore(s3Client, props.effectiveSnapshotBucket());
  }

  @Bean
  DynamoDbRecoveryStore dynamoDbRecoveryStore(
      DynamoDbClient dynamoDbClient,
      ObjectMapper objectMapper,
      S3CertifiedSnapshotBlobStore snapshotBlobStore) {
    return new DynamoDbRecoveryStore(dynamoDbClient, objectMapper, snapshotBlobStore);
  }

  @Bean
  AwsDynamoDbInventoryJournalStore awsDynamoDbInventoryJournalStore(
      DynamoDbLeaseStore leaseStore,
      DynamoDbJournalTransactionApplier journalApplier,
      DynamoDbOutboxStore outboxStore,
      DynamoDbRecoveryStore recoveryStore) {
    return new AwsDynamoDbInventoryJournalStore(
        leaseStore, journalApplier, outboxStore, recoveryStore);
  }

  @Bean
  InventoryGrpcServer inventoryGrpcServer(
      InventoryInfrastructureProperties props,
      ManageGrantBindingHandler manageGrantBindingHandler,
      InventoryLaneEnginePort laneEngine,
      InventoryJournalStorePort journalStore,
      LaneOwnershipPort ownership,
      PeerLaneGatewayPort peerGateway) {
    return new InventoryGrpcServer(
        props.effectiveGrpcBindAddress(),
        props.effectiveGrpcPort(),
        props.effectiveGrpcInternalAuthToken(),
        manageGrantBindingHandler,
        laneEngine,
        journalStore,
        ownership,
        peerGateway);
  }

  @Bean
  InventoryIdentityRevocationWorker inventoryIdentityRevocationWorker(
      InventoryInfrastructureProperties props,
      String processIncarnationToken,
      IdentityRevocationTracker revocationTracker,
      Clock clock) {
    return new InventoryIdentityRevocationWorker(
        props.workersEnabled(),
        props.kafkaBootstrapServers(),
        props.effectiveInstanceId(processIncarnationToken),
        revocationTracker::applyEventJson,
        clock);
  }

  @Bean
  InventoryRuntimeWorkers inventoryRuntimeWorkers(
      InventoryInfrastructureProperties props,
      ProcessHandoffHandler processHandoffHandler,
      InitializeInventoryHandler initializeInventoryHandler,
      ConfigurePolicyHandler configurePolicyHandler,
      CommitReservationHandler commitReservationHandler,
      FinalizeGuardHandler finalizeGuardHandler,
      ReleaseReservationHandler releaseReservationHandler,
      RestoreOrRetireHandler restoreOrRetireHandler,
      ExecuteEscrowTransferHandler executeEscrowTransferHandler,
      RecoverLaneHandler recoverLaneHandler,
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      InventoryJournalStorePort journalStore,
      LaneOwnershipPort ownership,
      FifoHandoffQueuePort fifoQueue,
      InventoryIdGenerator idGenerator,
      PeerLaneGatewayPort peerGateway,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      MeterRegistry meterRegistry) {
    InventoryRuntimeWorkers workers =
        new InventoryRuntimeWorkers(
            props.workersEnabled(),
            processHandoffHandler,
            initializeInventoryHandler,
            configurePolicyHandler,
            commitReservationHandler,
            finalizeGuardHandler,
            releaseReservationHandler,
            restoreOrRetireHandler,
            executeEscrowTransferHandler,
            recoverLaneHandler,
            laneEngine,
            publisher,
            journalStore,
            ownership,
            fifoQueue,
            idGenerator,
            peerGateway,
            sqsClient,
            kafkaTemplate,
            objectMapper,
            clock,
            props.commandsQueueName(),
            props.effectiveRecoveryQueueName(),
            props.bookingCommandsQueueName(),
            props.catalogRepliesQueueName(),
            props.campaignRepliesQueueName(),
            props.eventsTopic(),
            props.effectiveLeaseSeconds());
    Gauge.builder(
            "ticketing_inventory_poison_staged_total",
            workers,
            InventoryRuntimeWorkers::totalPoisonStagedCount)
        .register(meterRegistry);
    return workers;
  }
}
