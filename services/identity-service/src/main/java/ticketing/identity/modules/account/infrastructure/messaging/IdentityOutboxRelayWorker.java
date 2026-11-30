package ticketing.identity.modules.account.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.IdentityOutboxJpaEntity;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataIdentityOutboxRepository;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

/**
 * Production outbox relay publishing committed Identity domain events to Kafka {@code
 * ticketing.identity.events.v1} (complementing Debezium CDC).
 */
public final class IdentityOutboxRelayWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(IdentityOutboxRelayWorker.class);

  private final boolean enabled;
  private final SpringDataIdentityOutboxRepository outboxRepository;
  private final TransactionRunner transactions;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String eventsTopic;
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(1);

  public IdentityOutboxRelayWorker(
      boolean enabled,
      SpringDataIdentityOutboxRepository outboxRepository,
      TransactionRunner transactions,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String eventsTopic) {
    this.enabled = enabled;
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::relayPending, 500, 500, TimeUnit.MILLISECONDS);
    LOGGER.info("IdentityOutboxRelayWorker started targeting {}", eventsTopic);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  public void relayPending() {
    List<IdentityOutboxJpaEntity> pending =
        transactions.execute(
            () -> outboxRepository.findTop25ByStatusOrderByOccurredAtAsc("PENDING"));
    for (IdentityOutboxJpaEntity row : pending) {
      try {
        Map<String, Object> env = new LinkedHashMap<>();
        env.put("eventId", row.getId().toString());
        env.put("eventType", row.getEventType());
        env.put("aggregateId", row.getAggregateId().toString());
        env.put("payloadJson", row.getPayload());
        env.put("occurredAt", row.getOccurredAt().toString());
        kafkaTemplate.send(
            eventsTopic, row.getAggregateId().toString(), objectMapper.writeValueAsString(env));
        transactions.run(
            () -> {
              row.markPublished(clock.instant());
              outboxRepository.save(row);
            });
      } catch (JsonProcessingException | RuntimeException ex) {
        LOGGER.warn("Identity outbox relay error id={}: {}", row.getId(), ex.getMessage());
      }
    }
  }
}
