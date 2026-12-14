package ticketing.projection.modules.readmodel.infrastructure.realtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.RedisChannelHandler;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisConnectionStateAdapter;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.pubsub.RedisPubSubAdapter;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.net.SocketAddress;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.ports.outbound.RealtimeBrokerPort;

/**
 * Production isolated Projection Redis Pub/Sub broker enabling cross-instance realtime SSE fanout
 * on channel pattern {@code sse:booking:*}.
 */
public final class RedisPubSubRealtimeBroker implements RealtimeBrokerPort {
  private static final Logger LOGGER = LoggerFactory.getLogger(RedisPubSubRealtimeBroker.class);
  private static final String CHANNEL_PREFIX = "sse:booking:";

  private final RedisClient redisClient;
  private final ObjectMapper objectMapper;
  private final Map<UUID, List<Consumer<BookingStreamEvent>>> localListeners =
      new ConcurrentHashMap<>();
  private final AtomicReference<StatefulRedisConnection<String, String>> publishConnection =
      new AtomicReference<>();
  private final AtomicReference<StatefulRedisPubSubConnection<String, String>> subscribeConnection =
      new AtomicReference<>();
  private final ReentrantLock connectLock = new ReentrantLock();

  public RedisPubSubRealtimeBroker(
      String host, int port, String username, String password, ObjectMapper objectMapper) {
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    RedisURI.Builder uri = RedisURI.builder().withHost(host).withPort(port);
    if (username != null && !username.isBlank() && password != null && !password.isBlank()) {
      uri.withAuthentication(username, password.toCharArray());
    } else if (password != null && !password.isBlank()) {
      uri.withPassword(password.toCharArray());
    }
    this.redisClient = RedisClient.create(uri.build());
    this.redisClient.addListener(
        new RedisConnectionStateAdapter() {
          @Override
          public void onRedisConnected(
              RedisChannelHandler<?, ?> connection, SocketAddress socketAddress) {
            StatefulRedisPubSubConnection<String, String> current = subscribeConnection.get();
            if (current != null
                && connection instanceof StatefulRedisPubSubConnection<?, ?> pubSubConn
                && pubSubConn == current) {
              current
                  .async()
                  .psubscribe(CHANNEL_PREFIX + "*")
                  .whenComplete(
                      (ignored, err) -> {
                        if (err != null) {
                          LOGGER.warn(
                              "Failed to re-subscribe Projection Redis PubSub after reconnect: {}",
                              err.getMessage());
                        } else {
                          LOGGER.info(
                              "Re-subscribed Projection Redis PubSub to {}* after reconnect",
                              CHANNEL_PREFIX);
                        }
                      });
            }
          }
        });
  }

  @PostConstruct
  public void start() {
    try {
      ensureSubscribed();
      LOGGER.info("RedisPubSubRealtimeBroker subscribed to {}*", CHANNEL_PREFIX);
    } catch (RedisException ex) {
      LOGGER.warn("Initial Projection Redis PubSub connect deferred: {}", ex.getMessage());
    }
  }

  @PreDestroy
  public void stop() {
    StatefulRedisPubSubConnection<String, String> sub = subscribeConnection.getAndSet(null);
    if (sub != null) {
      sub.close();
    }
    StatefulRedisConnection<String, String> pub = publishConnection.getAndSet(null);
    if (pub != null) {
      pub.close();
    }
    redisClient.shutdown();
  }

  @Override
  public AutoCloseable subscribe(UUID bookingId, Consumer<BookingStreamEvent> listener) {
    try {
      ensureSubscribed();
    } catch (RedisException ex) {
      LOGGER.warn("Redis PubSub subscribe reconnect warning: {}", ex.getMessage());
    }
    List<Consumer<BookingStreamEvent>> bucket =
        localListeners.computeIfAbsent(bookingId, k -> new CopyOnWriteArrayList<>());
    bucket.add(listener);
    return () -> {
      bucket.remove(listener);
      if (bucket.isEmpty()) {
        localListeners.remove(bookingId, bucket);
      }
    };
  }

  @Override
  public void publish(BookingStreamEvent event) {
    String channel = CHANNEL_PREFIX + event.bookingId();
    try {
      String json = objectMapper.writeValueAsString(event);
      publisher().sync().publish(channel, json);
    } catch (RedisException | JsonProcessingException ex) {
      LOGGER.warn("Redis PubSub publish fallback to local listeners: {}", ex.getMessage());
      dispatchLocal(event);
    }
  }

  private void ensureSubscribed() {
    StatefulRedisPubSubConnection<String, String> sub = subscribeConnection.get();
    if (sub != null && sub.isOpen()) {
      return;
    }
    connectLock.lock();
    try {
      sub = subscribeConnection.get();
      if (sub != null && sub.isOpen()) {
        return;
      }
      sub = redisClient.connectPubSub();
      sub.addListener(
          new RedisPubSubAdapter<>() {
            @Override
            public void message(String pattern, String channel, String message) {
              try {
                BookingStreamEvent evt = objectMapper.readValue(message, BookingStreamEvent.class);
                dispatchLocal(evt);
              } catch (JsonProcessingException ex) {
                LOGGER.warn(
                    "Ignoring malformed SSE PubSub payload on {}: {}", channel, ex.getMessage());
              }
            }
          });
      sub.sync().psubscribe(CHANNEL_PREFIX + "*");
      subscribeConnection.set(sub);
    } finally {
      connectLock.unlock();
    }
  }

  private StatefulRedisConnection<String, String> publisher() {
    StatefulRedisConnection<String, String> pub = publishConnection.get();
    if (pub != null && pub.isOpen()) {
      return pub;
    }
    connectLock.lock();
    try {
      pub = publishConnection.get();
      if (pub == null || !pub.isOpen()) {
        pub = redisClient.connect();
        publishConnection.set(pub);
      }
      return pub;
    } finally {
      connectLock.unlock();
    }
  }

  private void dispatchLocal(BookingStreamEvent event) {
    List<Consumer<BookingStreamEvent>> listeners = localListeners.get(event.bookingId());
    if (listeners == null) {
      return;
    }
    for (Consumer<BookingStreamEvent> listener : listeners) {
      listener.accept(event);
    }
  }
}
