package ticketing.admission.modules.waitingroom.infrastructure.redis;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.admission.modules.waitingroom.application.models.CustomerQueueStatusView;
import ticketing.admission.modules.waitingroom.application.models.PublicRoomSnapshotView;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomReadPort;
import ticketing.admission.modules.waitingroom.domain.entities.QueueEntry;

/**
 * Production isolated Admission Redis accelerator ({@code redis-admission}) decorating the
 * authoritative PostgreSQL {@link WaitingRoomReadPort}. Accelerates public waiting-room snapshots
 * and per-customer queue-ahead rank lookups via Redis ZSET ({@code ZADD}/{@code ZRANK}/{@code
 * ZCARD}) while rebuilding cleanly from PostgreSQL {@code admission_db} on cache miss or Redis
 * flush (ADR-04).
 */
public final class RedisAdmissionAcceleratedReadPort implements WaitingRoomReadPort, AutoCloseable {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(RedisAdmissionAcceleratedReadPort.class);

  private final WaitingRoomReadPort authoritativeReadPort;
  private final RedisClient redisClient;
  private final ObjectMapper objectMapper;
  private final AtomicReference<StatefulRedisConnection<String, String>> connectionRef =
      new AtomicReference<>();

  public RedisAdmissionAcceleratedReadPort(
      WaitingRoomReadPort authoritativeReadPort,
      String host,
      int port,
      String username,
      String password,
      ObjectMapper objectMapper) {
    this.authoritativeReadPort =
        Objects.requireNonNull(authoritativeReadPort, "authoritativeReadPort required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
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
    String key = snapshotKey(campaignId);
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
    String key = customerStatusKey(campaignId, customerId);
    try {
      var sync = conn().sync();
      String cached = sync.get(key);
      if (cached != null) {
        CustomerQueueStatusView view =
            objectMapper.readValue(cached, CustomerQueueStatusView.class);
        if ("WAITING".equals(view.status())) {
          Long zrank = sync.zrank(queueZsetKey(campaignId), customerId.toString());
          if (zrank != null) {
            int pollSec = zrank > 5000 ? 25 : (zrank > 200 ? 8 : 3);
            return Optional.of(
                new CustomerQueueStatusView(
                    view.entryId(),
                    view.campaignId(),
                    view.status(),
                    view.assignedRank(),
                    zrank,
                    pollSec,
                    view.grantId(),
                    view.grantExpiresAt(),
                    view.boundPerformanceId(),
                    view.boundLaneId(),
                    view.bindingGeneration(),
                    view.bindingStatus(),
                    view.signedBindingEvidence()));
          }
        }
        return Optional.of(view);
      }
    } catch (RedisException | JsonProcessingException ex) {
      LOGGER.debug("Admission Redis customer status miss/rebuild: {}", ex.getMessage());
    }
    Optional<CustomerQueueStatusView> fresh =
        authoritativeReadPort.findCustomerStatus(campaignId, customerId, now);
    fresh.ifPresent(
        v -> {
          writeCache(key, v, 2L);
          if ("WAITING".equals(v.status()) && v.assignedRank() != null) {
            recordWaitingRank(campaignId, customerId, v.assignedRank());
          }
        });
    return fresh;
  }

  @Override
  public Optional<GrantBindingResolutionView> findGrantBinding(
      UUID grantId, long bindingGeneration) {
    return authoritativeReadPort.findGrantBinding(grantId, bindingGeneration);
  }

  @Override
  public List<PublicRoomSnapshotView> listAllPublicSnapshots(Instant now) {
    return authoritativeReadPort.listAllPublicSnapshots(now);
  }

  public void syncWaitingQueueZset(UUID campaignId, List<QueueEntry> rankedWaitingEntries) {
    if (rankedWaitingEntries == null || rankedWaitingEntries.isEmpty()) {
      return;
    }
    try {
      String zkey = queueZsetKey(campaignId);
      var sync = conn().sync();
      boolean added = false;
      for (QueueEntry entry : rankedWaitingEntries) {
        if (entry.assignedRank() != null) {
          sync.zadd(zkey, entry.assignedRank().doubleValue(), entry.customerId().toString());
          added = true;
        }
      }
      if (added) {
        sync.expire(zkey, 3600L);
      }
    } catch (RedisException ex) {
      LOGGER.debug("Admission Redis ZSET sync skipped: {}", ex.getMessage());
    }
  }

  public void removeCustomersFromZset(UUID campaignId, Collection<UUID> customerIds) {
    if (customerIds == null || customerIds.isEmpty()) {
      return;
    }
    try {
      String[] members = customerIds.stream().map(UUID::toString).toArray(String[]::new);
      conn().sync().zrem(queueZsetKey(campaignId), members);
      String[] statusKeys =
          customerIds.stream()
              .map(cid -> customerStatusKey(campaignId, cid))
              .toArray(String[]::new);
      conn().sync().del(statusKeys);
    } catch (RedisException ex) {
      LOGGER.debug("Admission Redis ZSET remove skipped: {}", ex.getMessage());
    }
  }

  public void evictCampaign(UUID campaignId) {
    try {
      conn().sync().del(snapshotKey(campaignId), queueZsetKey(campaignId));
    } catch (RedisException ex) {
      LOGGER.debug("Admission Redis evict ignored: {}", ex.getMessage());
    }
  }

  @Override
  public void close() {
    StatefulRedisConnection<String, String> c = connectionRef.getAndSet(null);
    if (c != null) {
      c.close();
    }
    redisClient.shutdown();
  }

  private void recordWaitingRank(UUID campaignId, UUID customerId, long rank) {
    try {
      String zkey = queueZsetKey(campaignId);
      conn().sync().zadd(zkey, (double) rank, customerId.toString());
      conn().sync().expire(zkey, 3600L);
    } catch (RedisException ex) {
      LOGGER.debug("Admission Redis ZADD skipped: {}", ex.getMessage());
    }
  }

  private void writeCache(String key, Object value, long ttlSeconds) {
    try {
      conn().sync().setex(key, ttlSeconds, objectMapper.writeValueAsString(value));
    } catch (RedisException | JsonProcessingException ex) {
      LOGGER.debug("Admission Redis write skipped: {}", ex.getMessage());
    }
  }

  private StatefulRedisConnection<String, String> conn() {
    StatefulRedisConnection<String, String> c = connectionRef.get();
    if (c != null && c.isOpen()) {
      return c;
    }
    StatefulRedisConnection<String, String> fresh = redisClient.connect();
    if (connectionRef.compareAndSet(c, fresh)) {
      if (c != null) {
        c.close();
      }
      return fresh;
    }
    fresh.close();
    StatefulRedisConnection<String, String> winner = connectionRef.get();
    return winner != null ? winner : redisClient.connect();
  }

  private static String snapshotKey(UUID campaignId) {
    return "adm:snapshot:" + campaignId;
  }

  private static String queueZsetKey(UUID campaignId) {
    return "adm:zqueue:" + campaignId;
  }

  private static String customerStatusKey(UUID campaignId, UUID customerId) {
    return "adm:status:" + campaignId + ":" + customerId;
  }
}
