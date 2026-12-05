package ticketing.identity.modules.account.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.IdentityOutboxJpaEntity;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataIdentityOutboxRepository;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

/**
 * Transactional outbox relay publishing committed Identity domain events to Kafka {@code
 * ticketing.identity.events.v1} using {@code FOR UPDATE SKIP LOCKED}, awaited broker ACKs,
 * exponential backoff, and {@code kafkaRelayEnabled} toggle to prevent double-publishing with
 * Debezium CDC.
 */
public final class IdentityOutboxRelayWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(IdentityOutboxRelayWorker.class);
  private static final long KAFKA_ACK_TIMEOUT_SECONDS = 5L;

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final SpringDataIdentityOutboxRepository outboxRepository;
  private final TransactionRunner transactions;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String eventsTopic;
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(1);

  public IdentityOutboxRelayWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      SpringDataIdentityOutboxRepository outboxRepository,
      TransactionRunner transactions,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String eventsTopic) {
    this.enabled = enabled;
    this.kafkaRelayEnabled = kafkaRelayEnabled;
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
  }

  @PostConstruct
  public void start() {
    if (!enabled || !kafkaRelayEnabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::relayPendingSafe, 500, 500, TimeUnit.MILLISECONDS);
    LOGGER.info("IdentityOutboxRelayWorker started targeting {}", eventsTopic);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  private void relayPendingSafe() {
    try {
      relayPending();
    } catch (Throwable ex) {
      LOGGER.warn("Identity outbox relay cycle error: {}", ex.getMessage());
    }
  }

  public void relayPending() {
    if (!kafkaRelayEnabled) {
      return;
    }
    transactions.run(
        () -> {
          Instant now = clock.instant();
          List<IdentityOutboxJpaEntity> batch = outboxRepository.findClaimableBatch(now);
          for (IdentityOutboxJpaEntity row : batch) {
            if (!"KAFKA".equalsIgnoreCase(row.getDestinationType())) {
              continue;
            }
            try {
              Map<String, Object> env = new LinkedHashMap<>();
              env.put("eventId", row.getId().toString());
              env.put("eventType", row.getEventType());
              env.put("aggregateId", row.getAggregateId().toString());
              env.put("payloadJson", row.getPayload());
              env.put("occurredAt", row.getOccurredAt().toString());
              String key =
                  row.getPartitionOrGroupKey() != null
                      ? row.getPartitionOrGroupKey()
                      : row.getAggregateId().toString();
              kafkaTemplate
                  .send(eventsTopic, key, objectMapper.writeValueAsString(env))
                  .get(KAFKA_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
              row.markPublished(clock.instant());
              outboxRepository.save(row);
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
              row.recordFailure(clock.instant());
              outboxRepository.save(row);
              return;
            } catch (JsonProcessingException
                | ExecutionException
                | TimeoutException
                | RuntimeException ex) {
              LOGGER.warn("Identity outbox relay error id={}: {}", row.getId(), ex.getMessage());
              row.recordFailure(clock.instant());
              outboxRepository.save(row);
            }
          }
        });
  }
}
