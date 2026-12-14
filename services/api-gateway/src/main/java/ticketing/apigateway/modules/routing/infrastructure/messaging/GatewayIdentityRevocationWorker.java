package ticketing.apigateway.modules.routing.infrastructure.messaging;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.apigateway.modules.routing.infrastructure.security.IdentityRevocationTracker;

/**
 * Per-instance Kafka consumer streaming {@code ticketing.identity.events.v1} into {@link
 * IdentityRevocationTracker} so suspended users and superseded eligibility versions are rejected at
 * the edge without waiting for JWT expiration (AUD-23).
 */
public final class GatewayIdentityRevocationWorker {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(GatewayIdentityRevocationWorker.class);

  private final boolean enabled;
  private final String bootstrapServers;
  private final String topic;
  private final String groupId;
  private final IdentityRevocationTracker tracker;
  private final Clock clock;
  private final AtomicBoolean running = new AtomicBoolean(false);
  private final ExecutorService executor =
      new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(2));
  private volatile KafkaConsumer<String, String> consumer;

  public GatewayIdentityRevocationWorker(
      boolean enabled,
      String bootstrapServers,
      String topic,
      String instanceId,
      IdentityRevocationTracker tracker,
      Clock clock) {
    this.enabled = enabled && bootstrapServers != null && !bootstrapServers.isBlank();
    this.bootstrapServers = bootstrapServers == null ? "" : bootstrapServers.trim();
    this.topic = Objects.requireNonNull(topic, "topic required");
    String suffix =
        (instanceId != null && !instanceId.isBlank())
            ? instanceId.trim()
            : UUID.randomUUID().toString().substring(0, 8);
    this.groupId = "api-gateway-revocation-" + suffix;
    this.tracker = Objects.requireNonNull(tracker, "tracker required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    running.set(true);
    executor.execute(this::runGuarded);
  }

  @PreDestroy
  public void stop() {
    running.set(false);
    KafkaConsumer<String, String> c = consumer;
    if (c != null) {
      c.wakeup();
    }
    executor.shutdownNow();
  }

  private void runGuarded() {
    while (running.get()) {
      try {
        consumeLoop();
      } catch (WakeupException ex) {
        if (!running.get()) {
          return;
        }
      } catch (RuntimeException ex) {
        LOGGER.debug("Gateway identity revocation consumer reconnect: {}", ex.getMessage());
        pauseBriefly();
      }
    }
  }

  private void consumeLoop() {
    Map<String, Object> props = new LinkedHashMap<>();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
    props.put(ConsumerConfig.RECONNECT_BACKOFF_MS_CONFIG, 1_000);
    props.put(ConsumerConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, 10_000);

    try (KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(props)) {
      this.consumer = kafkaConsumer;
      kafkaConsumer.subscribe(List.of(topic));
      while (running.get()) {
        ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofMillis(500));
        for (ConsumerRecord<String, String> record : records) {
          tracker.applyEventJson(record.value(), clock.instant());
        }
      }
    } finally {
      this.consumer = null;
    }
  }

  private static void pauseBriefly() {
    try {
      Thread.sleep(1_000L);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
    }
  }
}
