package ticketing.admission.modules.waitingroom.infrastructure.redis;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.admission.modules.waitingroom.application.models.CustomerQueueStatusView;
import ticketing.admission.modules.waitingroom.application.models.PublicRoomSnapshotView;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomReadPort;

/**
 * Production isolated Admission Redis accelerator ({@code redis-admission}) decorating the
 * authoritative PostgreSQL {@link WaitingRoomReadPort}. Accelerates public waiting-room snapshots
 * and per-customer status reads while safely rebuilding from PostgreSQL {@code admission_db} on
 * cache miss or Redis restart/loss (ADR-03).
 */
public final class RedisAdmissionAcceleratedReadPort implements WaitingRoomReadPort, AutoCloseable {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(RedisAdmissionAcceleratedReadPort.class);

  private final WaitingRoomReadPort authoritativeReadPort;
  private final RedisClient redisClient;
  private final ObjectMapper objectMapper;
  private volatile StatefulRedisConnection<String, String> connection;

  public RedisAdmissionAcceleratedReadPort(
      WaitingRoomReadPort authoritativeReadPort,
      String host,
      int port,
      String username,
      String password,
      ObjectMapper objectMapper) {
    this.authoritativeReadPort =
        Objects.requireNonNull(authoritativeReadPort, "authoritativeReadPort required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required");
    RedisURI.Builder uri = RedisURI.builder().withHost(host).withPort(port);
    if (username != null && !username.isBlank() && password != null && !password.isBlank()) {
      uri.withAuthentication(username, password.toCharArray());
    } else if (password != null && !password.isBlank()) {
      uri.withPassword(password.toCharArray());
    }
    this.redisClient = RedisClient.create(uri.build());
  }

  @Override
  public Optional<PublicRoomSnapshotView> findPublicSnapshot(UUID campaignId, Instant now) {
    String key = "adm:snapshot:" + campaignId;
    try {
      String cached = conn().sync().get(key);
      if (cached != null) {
        return Optional.of(objectMapper.readValue(cached, PublicRoomSnapshotView.class));
      }
    } catch (RedisException | JsonProcessingException ex) {
      LOGGER.debug(
          "Admission Redis snapshot miss/rebuild for campaign={}: {}", campaignId, ex.getMessage());
    }
    Optional<PublicRoomSnapshotView> fresh =
        authoritativeReadPort.findPublicSnapshot(campaignId, now);
    fresh.ifPresent(v -> writeCache(key, v, 2L));
    return fresh;
  }

  @Override
  public Optional<CustomerQueueStatusView> findCustomerStatus(
      UUID campaignId, UUID customerId, Instant now) {
    String key = "adm:status:" + campaignId + ":" + customerId;
    try {
      String cached = conn().sync().get(key);
      if (cached != null) {
        return Optional.of(objectMapper.readValue(cached, CustomerQueueStatusView.class));
      }
    } catch (RedisException | JsonProcessingException ex) {
      LOGGER.debug("Admission Redis customer status miss/rebuild: {}", ex.getMessage());
    }
    Optional<CustomerQueueStatusView> fresh =
        authoritativeReadPort.findCustomerStatus(campaignId, customerId, now);
    fresh.ifPresent(v -> writeCache(key, v, 2L));
    return fresh;
  }

  public void evictCampaign(UUID campaignId) {
    try {
      conn().sync().del("adm:snapshot:" + campaignId);
    } catch (RedisException ex) {
      LOGGER.debug("Admission Redis evict ignored: {}", ex.getMessage());
    }
  }

  @Override
  public void close() {
    StatefulRedisConnection<String, String> c = connection;
    if (c != null) {
      c.close();
    }
    redisClient.shutdown();
  }

  private void writeCache(String key, Object value, long ttlSeconds) {
    try {
      conn().sync().setex(key, ttlSeconds, objectMapper.writeValueAsString(value));
    } catch (RedisException | JsonProcessingException ex) {
      LOGGER.debug("Admission Redis write skipped: {}", ex.getMessage());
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
}
