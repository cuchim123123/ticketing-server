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
 * </ul>
 */
public final class S3AndRedisPublicSnapshotStore implements PublicSnapshotStorePort, AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(S3AndRedisPublicSnapshotStore.class);

  private final S3Client s3Client;
  private final String bucketName;
  private final RedisClient redisClient;
  private final ObjectMapper objectMapper;
  private volatile StatefulRedisConnection<String, String> connection;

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
  public synchronized boolean publishWithGenerationFence(
      String snapshotKey, long generation, String payloadJson, Instant publishedAt) {
    Optional<PublicSnapshotDocument> current = findSnapshot(snapshotKey);
    if (current.isPresent()) {
      if (current.get().purged() && generation <= current.get().generation()) {
        return false;
      }
      if (generation < current.get().generation()) {
        return false;
      }
    }
    String etag = "gen-" + generation + "-" + Integer.toHexString(payloadJson.hashCode());
    PublicSnapshotDocument doc =
        new PublicSnapshotDocument(snapshotKey, generation, etag, payloadJson, false, publishedAt);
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
      writeCache(snapshotKey, doc);
      return true;
    } catch (SdkException | JsonProcessingException ex) {
      LOGGER.warn("Failed publishing S3 snapshot key={}: {}", snapshotKey, ex.getMessage());
      return false;
    }
  }

  @Override
  public synchronized boolean purgeWithPrivacyTombstone(
      String snapshotKey, long generation, Instant purgedAt) {
    String s3Key = s3Key(snapshotKey);
    PublicSnapshotDocument tombstone =
        new PublicSnapshotDocument(
            snapshotKey, generation, "purged-gen-" + generation, "{}", true, purgedAt);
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
  }

  @Override
  public Optional<PublicSnapshotDocument> findSnapshot(String snapshotKey) {
    try {
      String cached = conn().sync().get(cacheKey(snapshotKey));
      if (cached != null) {
        return Optional.of(objectMapper.readValue(cached, PublicSnapshotDocument.class));
      }
    } catch (RedisException | JsonProcessingException ex) {
      LOGGER.debug("Projection Redis snapshot cache miss: {}", ex.getMessage());
    }
    Optional<PublicSnapshotDocument> tomb = readFromS3(tombstoneKey(snapshotKey));
    if (tomb.isPresent()) {
      writeCache(snapshotKey, tomb.get());
      return tomb;
    }
    Optional<PublicSnapshotDocument> live = readFromS3(s3Key(snapshotKey));
    live.ifPresent(doc -> writeCache(snapshotKey, doc));
    return live;
  }

  @Override
  public void close() {
    StatefulRedisConnection<String, String> c = connection;
    if (c != null) {
      c.close();
    }
    redisClient.shutdown();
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

  private void writeCache(String snapshotKey, PublicSnapshotDocument doc) {
    try {
      conn().sync().setex(cacheKey(snapshotKey), 30, objectMapper.writeValueAsString(doc));
    } catch (RedisException | JsonProcessingException ex) {
      LOGGER.debug("Projection Redis cache write skipped: {}", ex.getMessage());
    }
  }

  private StatefulRedisConnection<String, String> conn() {
    StatefulRedisConnection<String, String> c = connection;
    if (c == null || !c.isOpen()) {
      synchronized (this) {
        c = connection;
        if (c == null || !c.isOpen()) {
          c = redisClient.connect();
          connection = c;
        }
      }
    }
    return c;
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
