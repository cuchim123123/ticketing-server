package ticketing.projection.modules.readmodel.infrastructure.storage;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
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
 * Production S3 + isolated Projection Redis generation-fenced public snapshot store (O-11).
 *
 * <p>Guarantees:
 *
 * <ul>
 *   <li>Stale lower-generation publishers NEVER overwrite a higher visible generation.
 *   <li>{@code PUBLIC -> RESTRICTED} purges delete the live public S3 object, evict Redis cache,
 *       and write a durable privacy tombstone marker blocking delayed public resurrection.
 *   <li>Higher-generation re-publication clears superseded tombstones cleanly.
 * </ul>
 */
public final class S3AndRedisPublicSnapshotStore implements PublicSnapshotStorePort, AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(S3AndRedisPublicSnapshotStore.class);
  private static final String NEGATIVE_MISS_SENTINEL = "__ABSENT__";
  private static final long POSITIVE_CACHE_TTL_SECONDS = 30L;
  private static final long NEGATIVE_CACHE_TTL_SECONDS = 5L;

  private final S3Client s3Client;
  private final String bucketName;
  private final RedisClient redisClient;
  private final ObjectMapper objectMapper;
  private final AtomicReference<StatefulRedisConnection<String, String>> connection =
      new AtomicReference<>();
  private final ReentrantLock connectLock = new ReentrantLock();
  private final ConcurrentHashMap<String, ReentrantLock> missFillLocks = new ConcurrentHashMap<>();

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

  @Override
  public boolean publishWithGenerationFence(
      String snapshotKey, long generation, String payloadJson, Instant publishedAt) {
    ReentrantLock keyLock =
        missFillLocks.computeIfAbsent(snapshotKey, ignored -> new ReentrantLock());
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
      } catch (SdkException | JsonProcessingException ex) {
        LOGGER.warn("Failed publishing S3 snapshot key={}: {}", snapshotKey, ex.getMessage());
        return false;
      }
    } finally {
      keyLock.unlock();
    }
  }

  @Override
  public boolean purgeWithPrivacyTombstone(String snapshotKey, long generation, Instant purgedAt) {
    ReentrantLock keyLock =
        missFillLocks.computeIfAbsent(snapshotKey, ignored -> new ReentrantLock());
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
      } catch (SdkException | JsonProcessingException ex) {
        LOGGER.warn("Failed purging S3 snapshot key={}: {}", snapshotKey, ex.getMessage());
        return false;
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
    ReentrantLock keyLock =
        missFillLocks.computeIfAbsent(snapshotKey, ignored -> new ReentrantLock());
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
    } catch (SdkException | JsonProcessingException ex) {
      LOGGER.debug("S3 read miss key={}: {}", key, ex.getMessage());
      return Optional.empty();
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
      conn()
          .sync()
          .setex(
              cacheKey(snapshotKey),
              POSITIVE_CACHE_TTL_SECONDS,
              objectMapper.writeValueAsString(doc));
    } catch (RedisException | JsonProcessingException ex) {
      LOGGER.debug("Projection Redis cache write skipped: {}", ex.getMessage());
    }
  }

  private void writeNegativeCache(String snapshotKey) {
    try {
      conn()
          .sync()
          .setex(cacheKey(snapshotKey), NEGATIVE_CACHE_TTL_SECONDS, NEGATIVE_MISS_SENTINEL);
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
