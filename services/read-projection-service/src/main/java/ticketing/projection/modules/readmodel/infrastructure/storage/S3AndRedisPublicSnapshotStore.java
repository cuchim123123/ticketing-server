package ticketing.projection.modules.readmodel.infrastructure.storage;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;
import ticketing.projection.modules.readmodel.domain.valueobjects.PublicSnapshotDocument;

/**
 * Production S3 + isolated Projection Redis generation-fenced public snapshot store (O-11, AUD-25).
 *
 * <p>Guarantees:
 *
 * <ul>
 *   <li>Bounded 256-stripe lock array (zero unbounded per-key lock memory growth).
 *   <li>Fail-closed S3 reads/writes: transient S3 failures propagate for durable outbox retry
 *       instead of masquerading as missing keys or tombstones.
 *   <li>Atomic Redis Lua generation-CAS cache writes preventing stale public snapshots from
 *       overwriting newer generations or same-generation privacy tombstones.
 * </ul>
 */
public final class S3AndRedisPublicSnapshotStore implements PublicSnapshotStorePort, AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(S3AndRedisPublicSnapshotStore.class);
  private static final String NEGATIVE_MISS_SENTINEL = "__ABSENT__";
  private static final long POSITIVE_CACHE_TTL_SECONDS = 30L;
  private static final long NEGATIVE_CACHE_TTL_SECONDS = 5L;
  private static final int LOCK_STRIPE_COUNT = 256;

  private static final String LUA_GENERATION_CAS_SET =
      "local meta = redis.call('GET', KEYS[2]) "
          + "local newGen = tonumber(ARGV[3]) "
          + "local newPurged = tonumber(ARGV[4]) "
          + "if meta then "
          + "  local sep = string.find(meta, ':', 1, true) "
          + "  if sep then "
          + "    local oldGen = tonumber(string.sub(meta, 1, sep - 1)) or -1 "
          + "    local oldPurged = tonumber(string.sub(meta, sep + 1)) or 0 "
          + "    if newGen < oldGen then return 0 end "
          + "    if newGen == oldGen and oldPurged == 1 and newPurged == 0 then return 0 end "
          + "  end "
          + "end "
          + "redis.call('SETEX', KEYS[1], tonumber(ARGV[1]), ARGV[2]) "
          + "redis.call('SETEX', KEYS[2], tonumber(ARGV[1]), ARGV[3] .. ':' .. ARGV[4]) "
          + "return 1";

  private final S3Client s3Client;
  private final String bucketName;
  private final RedisClient redisClient;
  private final ObjectMapper objectMapper;
  private final AtomicReference<StatefulRedisConnection<String, String>> connection =
      new AtomicReference<>();
  private final ReentrantLock connectLock = new ReentrantLock();
  private final ReentrantLock[] lockStripes = createStripes();

  public S3AndRedisPublicSnapshotStore(
      S3Client s3Client,
      String bucketName,
      String redisHost,
      int redisPort,
      String redisUsername,
      String redisPassword,
      ObjectMapper objectMapper) {
    this.s3Client = Objects.requireNonNull(s3Client, "s3Client required");
    this.bucketName = Objects.requireNonNull(bucketName, "bucketName required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    RedisURI.Builder uri = RedisURI.builder().withHost(redisHost).withPort(redisPort);
    if (redisUsername != null
        && !redisUsername.isBlank()
        && redisPassword != null
        && !redisPassword.isBlank()) {
      uri.withAuthentication(redisUsername, redisPassword.toCharArray());
    } else if (redisPassword != null && !redisPassword.isBlank()) {
      uri.withPassword(redisPassword.toCharArray());
    }
    this.redisClient = RedisClient.create(uri.build());
  }

  private static ReentrantLock[] createStripes() {
    ReentrantLock[] stripes = new ReentrantLock[LOCK_STRIPE_COUNT];
    for (int i = 0; i < LOCK_STRIPE_COUNT; i++) {
      stripes[i] = new ReentrantLock();
    }
    return stripes;
  }

  private ReentrantLock lockFor(String snapshotKey) {
    return lockStripes[Math.floorMod(snapshotKey.hashCode(), LOCK_STRIPE_COUNT)];
  }

  @Override
  public boolean publishWithGenerationFence(
      String snapshotKey, long generation, String payloadJson, Instant publishedAt) {
    ReentrantLock keyLock = lockFor(snapshotKey);
    keyLock.lock();
    try {
      Optional<PublicSnapshotDocument> current = readAuthoritativeFromS3(snapshotKey);
      if (current.isPresent()) {
        if (current.get().purged() && generation <= current.get().generation()) {
          return false;
        }
        if (generation < current.get().generation()) {
          return false;
        }
      }
      String etag =
          "\"gen-" + generation + "-" + Integer.toHexString(payloadJson.hashCode()) + "\"";
      PublicSnapshotDocument doc =
          new PublicSnapshotDocument(
              snapshotKey, generation, etag, payloadJson, false, publishedAt);
      String s3Key = s3Key(snapshotKey);
      try {
        s3Client.putObject(
            PutObjectRequest.builder()
                .bucket(bucketName)
                .key(s3Key)
                .contentType("application/json")
                .metadata(Map.of("generation", Long.toString(generation), "etag", etag))
                .build(),
            RequestBody.fromString(objectMapper.writeValueAsString(doc), StandardCharsets.UTF_8));
        if (current.isPresent()
            && current.get().purged()
            && generation > current.get().generation()) {
          s3Client.deleteObject(
              DeleteObjectRequest.builder()
                  .bucket(bucketName)
                  .key(tombstoneKey(snapshotKey))
                  .build());
        }
        writeCache(snapshotKey, doc);
        return true;
      } catch (JsonProcessingException ex) {
        throw new IllegalStateException(
            "Failed serializing S3 public snapshot key=" + snapshotKey, ex);
      } catch (SdkException ex) {
        LOGGER.warn("Failed publishing S3 snapshot key={}: {}", snapshotKey, ex.getMessage());
        throw ex;
      }
    } finally {
      keyLock.unlock();
    }
  }

  @Override
  public boolean purgeWithPrivacyTombstone(String snapshotKey, long generation, Instant purgedAt) {
    ReentrantLock keyLock = lockFor(snapshotKey);
    keyLock.lock();
    try {
      Optional<PublicSnapshotDocument> current = readAuthoritativeFromS3(snapshotKey);
      if (current.isPresent() && generation < current.get().generation()) {
        return false;
      }
      String s3Key = s3Key(snapshotKey);
      PublicSnapshotDocument tombstone =
          new PublicSnapshotDocument(
              snapshotKey, generation, "\"purged-gen-" + generation + "\"", "{}", true, purgedAt);
      try {
        s3Client.deleteObject(DeleteObjectRequest.builder().bucket(bucketName).key(s3Key).build());
        s3Client.putObject(
            PutObjectRequest.builder()
                .bucket(bucketName)
                .key(tombstoneKey(snapshotKey))
                .contentType("application/json")
                .build(),
            RequestBody.fromString(
                objectMapper.writeValueAsString(tombstone), StandardCharsets.UTF_8));
        writeCache(snapshotKey, tombstone);
        return true;
      } catch (JsonProcessingException ex) {
        throw new IllegalStateException(
            "Failed serializing S3 privacy tombstone key=" + snapshotKey, ex);
      } catch (SdkException ex) {
        LOGGER.warn("Failed purging S3 snapshot key={}: {}", snapshotKey, ex.getMessage());
        throw ex;
      }
    } finally {
      keyLock.unlock();
    }
  }

  @Override
  public Optional<PublicSnapshotDocument> findSnapshot(String snapshotKey) {
    Optional<Optional<PublicSnapshotDocument>> fastHit = readCache(snapshotKey);
    if (fastHit.isPresent()) {
      return fastHit.get();
    }
    // Single-flight S3 fill prevents cache-penetration thundering herds on missing or expired keys.
    ReentrantLock keyLock = lockFor(snapshotKey);
    keyLock.lock();
    try {
      Optional<Optional<PublicSnapshotDocument>> secondHit = readCache(snapshotKey);
      if (secondHit.isPresent()) {
        return secondHit.get();
      }
      Optional<PublicSnapshotDocument> authoritative = readAuthoritativeFromS3(snapshotKey);
      if (authoritative.isPresent()) {
        writeCache(snapshotKey, authoritative.get());
      } else {
        writeNegativeCache(snapshotKey);
      }
      return authoritative;
    } finally {
      keyLock.unlock();
    }
  }

  @Override
  public void close() {
    StatefulRedisConnection<String, String> c = connection.getAndSet(null);
    if (c != null) {
      c.close();
    }
    redisClient.shutdown();
  }

  private Optional<PublicSnapshotDocument> readAuthoritativeFromS3(String snapshotKey) {
    Optional<PublicSnapshotDocument> tomb = readFromS3(tombstoneKey(snapshotKey));
    Optional<PublicSnapshotDocument> live = readFromS3(s3Key(snapshotKey));
    if (tomb.isPresent() && live.isPresent()) {
      return tomb.get().generation() >= live.get().generation() ? tomb : live;
    }
    return tomb.isPresent() ? tomb : live;
  }

  private Optional<PublicSnapshotDocument> readFromS3(String key) {
    try {
      ResponseBytes<GetObjectResponse> bytes =
          s3Client.getObjectAsBytes(GetObjectRequest.builder().bucket(bucketName).key(key).build());
      return Optional.of(
          objectMapper.readValue(bytes.asUtf8String(), PublicSnapshotDocument.class));
    } catch (NoSuchKeyException ex) {
      return Optional.empty();
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Corrupt S3 public snapshot JSON at key=" + key, ex);
    } catch (SdkException ex) {
      LOGGER.warn("Authoritative S3 read failed for key={}: {}", key, ex.getMessage());
      throw ex;
    }
  }

  private Optional<Optional<PublicSnapshotDocument>> readCache(String snapshotKey) {
    try {
      String cached = conn().sync().get(cacheKey(snapshotKey));
      if (cached == null) {
        return Optional.empty();
      }
      if (NEGATIVE_MISS_SENTINEL.equals(cached)) {
        return Optional.of(Optional.empty());
      }
      return Optional.of(Optional.of(objectMapper.readValue(cached, PublicSnapshotDocument.class)));
    } catch (RedisException | JsonProcessingException ex) {
      LOGGER.debug("Projection Redis snapshot cache miss: {}", ex.getMessage());
      return Optional.empty();
    }
  }

  private void writeCache(String snapshotKey, PublicSnapshotDocument doc) {
    try {
      String payload = objectMapper.writeValueAsString(doc);
      String key = cacheKey(snapshotKey);
      conn()
          .sync()
          .eval(
              LUA_GENERATION_CAS_SET,
              ScriptOutputType.INTEGER,
              new String[] {key, key + ":meta"},
              Long.toString(POSITIVE_CACHE_TTL_SECONDS),
              payload,
              Long.toString(doc.generation()),
              doc.purged() ? "1" : "0");
    } catch (RedisException | JsonProcessingException ex) {
      LOGGER.debug("Projection Redis cache CAS write skipped: {}", ex.getMessage());
    }
  }

  private void writeNegativeCache(String snapshotKey) {
    try {
      conn()
          .sync()
          .set(
              cacheKey(snapshotKey),
              NEGATIVE_MISS_SENTINEL,
              SetArgs.Builder.nx().ex(NEGATIVE_CACHE_TTL_SECONDS));
    } catch (RedisException ex) {
      LOGGER.debug("Projection Redis negative cache write skipped: {}", ex.getMessage());
    }
  }

  private StatefulRedisConnection<String, String> conn() {
    StatefulRedisConnection<String, String> c = connection.get();
    if (c != null && c.isOpen()) {
      return c;
    }
    connectLock.lock();
    try {
      c = connection.get();
      if (c == null || !c.isOpen()) {
        c = redisClient.connect();
        connection.set(c);
      }
      return c;
    } finally {
      connectLock.unlock();
    }
  }

  private static String s3Key(String snapshotKey) {
    return "snapshots/" + snapshotKey.replace(':', '/') + ".json";
  }

  private static String tombstoneKey(String snapshotKey) {
    return "tombstones/" + snapshotKey.replace(':', '/') + ".json";
  }

  private static String cacheKey(String snapshotKey) {
    return "prj:snap:" + snapshotKey;
  }
}
