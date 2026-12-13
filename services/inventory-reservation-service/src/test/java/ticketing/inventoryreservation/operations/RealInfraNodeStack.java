package ticketing.inventoryreservation.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.sqs.SqsClient;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.UuidInventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.AwsDynamoDbInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbJournalTransactionApplier;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbLeaseStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbOutboxStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbRecoveryStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.S3CertifiedSnapshotBlobStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.LeaseOwnershipCoordinator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.publisher.OrderedLaneMutationPublisher;
import ticketing.inventoryreservation.modules.inventory.infrastructure.recovery.DeterministicLaneStateReconstructor;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisClusterConnectionManager;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisClusterLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLaneCodec;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLaneKeySpace;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLaneRebuilder;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaScriptExecutor;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaScriptRegistry;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.AwsSqsFifoHandoffQueueAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.workers.BoundedLaneGroupParallelRunner;

/**
 * Reusable real-infrastructure runtime stack connecting production adapters to live 6-node Redis
 * Cluster, DynamoDB Local, and LocalStack SQS FIFO for integration & benchmark suites.
 */
final class RealInfraNodeStack implements AutoCloseable {
  static final String PERSISTENCE_QUEUE = "inventory-persistence.fifo";
  private static final String REDIS_NODES =
      System.getProperty(
          "ticketing.realInfra.redisNodes",
          "redis://127.0.0.1:7001,redis://127.0.0.1:7002,redis://127.0.0.1:7003");
  private static final String REDIS_USER =
      System.getProperty("ticketing.realInfra.redisUser", "inventory_app");
  private static final String REDIS_PASS =
      System.getProperty("ticketing.realInfra.redisPass", "local-inventory-redis-pass");
  private static final String DYNAMO_ENDPOINT =
      System.getProperty("ticketing.realInfra.dynamodbEndpoint", "http://127.0.0.1:8000");
  private static final String SQS_ENDPOINT =
      System.getProperty("ticketing.realInfra.sqsEndpoint", "http://127.0.0.1:4566");
  private static final String S3_ENDPOINT =
      System.getProperty("ticketing.realInfra.s3Endpoint", SQS_ENDPOINT);
  private static final String SNAPSHOT_BUCKET = "ticketing-inventory-snapshots";
  private static final String AWS_REGION = "ap-southeast-1";

  static final class AdjustableClock extends Clock {
    private final AtomicReference<Instant> current;

    AdjustableClock(Instant start) {
      this.current = new AtomicReference<>(start);
    }

    void advanceSeconds(long seconds) {
      current.updateAndGet(t -> t.plusSeconds(seconds));
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return current.get();
    }
  }

  final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
  final AdjustableClock clock;
  final Sha256HashAdapter hash = new Sha256HashAdapter();
  final UuidInventoryIdGenerator ids = new UuidInventoryIdGenerator();
  final RedisClusterConnectionManager redisConn;
  final RedisLuaScriptExecutor luaExec;
  final RedisClusterLuaLaneEngine engine;
  final DynamoDbClient dynamoDb;
  final SqsClient sqs;
  final S3Client s3;
  final DynamoDbLeaseStore leaseStore;
  final DynamoDbJournalTransactionApplier journalApplier;
  final AwsDynamoDbInventoryJournalStore journal;
  final AwsSqsFifoHandoffQueueAdapter fifoQueue;
  final LeaseOwnershipCoordinator ownership;
  final OrderedLaneMutationPublisher publisher;
  final BoundedLaneGroupParallelRunner laneGroupRunner;

  final InitializeInventoryHandler init;
  final ConfigurePolicyHandler policy;
  final ReserveInventoryHandler reserve;
  final CommitReservationHandler commit;
  final ReleaseReservationHandler release;
  final FinalizeGuardHandler finalizeGuard;
  final ManageGrantBindingHandler binding;
  final ProcessHandoffHandler worker;
  final RecoverLaneHandler recover;

  RealInfraNodeStack(String instanceId, AdjustableClock clock, int leaseSeconds) {
    this(instanceId, clock, leaseSeconds, 0L, 0);
  }

  RealInfraNodeStack(
      String instanceId,
      AdjustableClock clock,
      int leaseSeconds,
      long leaseCacheTtlNanos,
      int sqsReceiveWaitSeconds) {
    this.clock = clock;
    this.redisConn =
        new RedisClusterConnectionManager(REDIS_NODES, REDIS_USER, REDIS_PASS, "127.0.0.1");
    this.luaExec = new RedisLuaScriptExecutor(redisConn, new RedisLuaScriptRegistry(), hash);
    this.luaExec.preloadAllPrimaries();
    RedisLaneCodec codec = new RedisLaneCodec(mapper);
    RedisLaneRebuilder rebuilder = new RedisLaneRebuilder(redisConn, codec);
    this.engine = new RedisClusterLuaLaneEngine(redisConn, luaExec, codec, rebuilder, hash);

    var creds = StaticCredentialsProvider.create(AwsBasicCredentials.create("local", "local"));
    this.dynamoDb =
        DynamoDbClient.builder()
            .region(Region.of(AWS_REGION))
            .credentialsProvider(creds)
            .endpointOverride(URI.create(DYNAMO_ENDPOINT))
            .build();
    this.sqs =
        SqsClient.builder()
            .region(Region.of(AWS_REGION))
            .credentialsProvider(creds)
            .endpointOverride(URI.create(SQS_ENDPOINT))
            .build();
    this.s3 =
        S3Client.builder()
            .region(Region.of(AWS_REGION))
            .credentialsProvider(creds)
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
            .endpointOverride(URI.create(S3_ENDPOINT))
            .build();
    ensureSnapshotBucket(this.s3);

    this.leaseStore = new DynamoDbLeaseStore(dynamoDb, mapper);
    this.journalApplier = new DynamoDbJournalTransactionApplier(dynamoDb, hash, mapper);
    var outboxStore = new DynamoDbOutboxStore(dynamoDb, mapper);
    var blobStore = new S3CertifiedSnapshotBlobStore(s3, SNAPSHOT_BUCKET);
    var recoveryStore = new DynamoDbRecoveryStore(dynamoDb, mapper, blobStore);
    this.journal =
        new AwsDynamoDbInventoryJournalStore(
            leaseStore, journalApplier, outboxStore, recoveryStore);
    this.fifoQueue =
        new AwsSqsFifoHandoffQueueAdapter(sqs, PERSISTENCE_QUEUE, mapper, sqsReceiveWaitSeconds);
    this.ownership =
        new LeaseOwnershipCoordinator(
            journal, instanceId, Duration.ofSeconds(3), leaseCacheTtlNanos);
    this.publisher = new OrderedLaneMutationPublisher(engine, fifoQueue, ownership, hash, clock);
    this.publisher.attachJournalStore(journal);
    this.laneGroupRunner = new BoundedLaneGroupParallelRunner(4);
    var reconstructor = new DeterministicLaneStateReconstructor(hash, mapper);

    this.init =
        new InitializeInventoryHandler(engine, publisher, ownership, journal, leaseSeconds, clock);
    this.policy = new ConfigurePolicyHandler(engine, publisher, ownership, journal, null, clock);
    this.reserve = new ReserveInventoryHandler(engine, publisher, ownership, hash, ids, clock);
    this.commit = new CommitReservationHandler(engine, publisher, ownership, clock);
    this.release = new ReleaseReservationHandler(engine, publisher, ownership, clock);
    this.finalizeGuard = new FinalizeGuardHandler(engine, publisher, ownership, clock);
    this.binding = new ManageGrantBindingHandler(engine, publisher, ownership, clock);
    this.worker =
        new ProcessHandoffHandler(
            fifoQueue,
            journal,
            reconstructor,
            ids,
            clock,
            50,
            publisher,
            laneGroupRunner,
            null,
            engine);
    this.recover =
        new RecoverLaneHandler(
            engine,
            fifoQueue,
            journal,
            worker,
            reconstructor,
            publisher,
            ids,
            ownership.clockSkewMargin(),
            clock);
  }

  int drainAll(int maxRounds) {
    int total = 0;
    int empty = 0;
    for (int i = 0; i < maxRounds; i++) {
      var r = worker.execute(new ProcessHandoffCommand(10));
      int count = r.appliedBatches() + r.duplicateBatches() + r.sealsProcessed() + r.poisonStaged();
      total += count;
      if (count == 0) {
        if (++empty >= 4) {
          break;
        }
      } else {
        empty = 0;
      }
    }
    return total;
  }

  void wipeLaneKeysInRealRedis(LaneKey laneKey) {
    redisConn.sync().del(RedisLaneKeySpace.allLaneKeys(RedisLaneKeySpace.hashTag(laneKey)));
  }

  static OfferPolicy offer(
      UUID offerId,
      UUID campId,
      UUID perfId,
      UUID catId,
      InventorySourceType src,
      Integer cap,
      int campLimit,
      int perfLimit,
      boolean requiresPermit,
      Instant now) {
    return new OfferPolicy(
        offerId,
        campId,
        perfId,
        catId,
        1L,
        200_000L,
        "VND",
        src,
        cap,
        now.minusSeconds(60),
        now.plusSeconds(86_400),
        now.plusSeconds(86_400),
        now.plusSeconds(172_800),
        600,
        campLimit,
        perfLimit,
        requiresPermit,
        true);
  }

  private static void ensureSnapshotBucket(S3Client client) {
    try {
      client.createBucket(CreateBucketRequest.builder().bucket(SNAPSHOT_BUCKET).build());
    } catch (S3Exception ignored) {
      return;
    }
  }

  @Override
  public void close() {
    laneGroupRunner.close();
    redisConn.close();
    dynamoDb.close();
    sqs.close();
    s3.close();
  }
}
