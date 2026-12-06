package ticketing.identity.modules.account.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.IdentityKafkaOutboxCursorJpaEntity;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.IdentityKafkaOutboxJpaEntity;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.IdentitySchedulerLeaseJpaEntity;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataIdentityKafkaOutboxCursorRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataIdentityKafkaOutboxRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataIdentitySchedulerLeaseRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.UuidGenerator;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

/**
 * 3-phase per-group cursor transactional outbox relay publishing committed Identity domain events
 * to Kafka {@code ticketing.identity.events.v1} outside DB transactions (when {@code
 * kafkaRelayEnabled=true}) and executing fenced retention pruning on {@code kafka_outbox_events} in
 * both CDC and fallback-relay modes (AUD-01, AUD-04).
 */
public final class IdentityOutboxRelayWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(IdentityOutboxRelayWorker.class);
  private static final long KAFKA_ACK_TIMEOUT_SECONDS = 5L;
  private static final Duration OUTBOX_GROUP_LEASE = Duration.ofSeconds(20);
  private static final Duration KAFKA_RETENTION = Duration.ofDays(7);
  private static final long LEASE_SECONDS = 25L;
  private static final int MAX_GROUPS_PER_POLL = 16;
  private static final int MAX_ROWS_PER_GROUP = 25;
  private static final int MAX_OUTBOX_ATTEMPTS = 20;
  private static final String LEASE_KAFKA_PRUNE = "identity-kafka-outbox-prune";

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final SpringDataIdentityKafkaOutboxRepository kafkaOutboxRepository;
  private final SpringDataIdentityKafkaOutboxCursorRepository kafkaCursorRepository;
  private final SpringDataIdentitySchedulerLeaseRepository leaseRepository;
  private final TransactionRunner transactions;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String eventsTopic;
  private final String instanceId = "identity-" + UuidGenerator.nextUuidV7();
  private final ScheduledExecutorService executor = new ScheduledThreadPoolExecutor(2);

  private record ClaimedKafkaGroup(
      String groupKey,
      long lastPublishedSeq,
      long fenceToken,
      int attemptCount,
      List<IdentityKafkaOutboxJpaEntity> rows) {}

  public IdentityOutboxRelayWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      SpringDataIdentityKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataIdentityKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataIdentitySchedulerLeaseRepository leaseRepository,
      TransactionRunner transactions,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String eventsTopic) {
    this.enabled = enabled;
    this.kafkaRelayEnabled = kafkaRelayEnabled;
    this.kafkaOutboxRepository =
        Objects.requireNonNull(kafkaOutboxRepository, "kafkaOutboxRepository required");
    this.kafkaCursorRepository =
        Objects.requireNonNull(kafkaCursorRepository, "kafkaCursorRepository required");
    this.leaseRepository = Objects.requireNonNull(leaseRepository, "leaseRepository required");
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
    if (kafkaRelayEnabled) {
      executor.scheduleWithFixedDelay(this::relayPendingSafe, 500, 500, TimeUnit.MILLISECONDS);
    }
    executor.scheduleWithFixedDelay(
        this::pruneKafkaOutboxSafe, 60_000, 300_000, TimeUnit.MILLISECONDS);
    LOGGER.info(
        "IdentityOutboxRelayWorker started holder={} kafkaRelay={} topic={}",
        instanceId,
        kafkaRelayEnabled,
        eventsTopic);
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

  private void pruneKafkaOutboxSafe() {
    try {
      pruneKafkaOutbox();
    } catch (Throwable ex) {
      LOGGER.warn("Identity kafka_outbox_events prune error: {}", ex.getMessage());
    }
  }

  public void relayPending() {
    if (!kafkaRelayEnabled) {
      return;
    }
    Instant claimNow = clock.instant();
    List<ClaimedKafkaGroup> claimed =
        transactions.execute(
            () -> {
              List<IdentityKafkaOutboxCursorJpaEntity> cursors =
                  kafkaCursorRepository.claimReadyGroups(
                      instanceId, claimNow, claimNow.plus(OUTBOX_GROUP_LEASE), MAX_GROUPS_PER_POLL);
              List<ClaimedKafkaGroup> groups = new ArrayList<>(cursors.size());
              for (IdentityKafkaOutboxCursorJpaEntity cursor : cursors) {
                List<IdentityKafkaOutboxJpaEntity> rows =
                    kafkaOutboxRepository.findContiguousRange(
                        cursor.getGroupKey(),
                        cursor.getLastPublishedSeq(),
                        cursor.getLastIssuedSeq(),
                        MAX_ROWS_PER_GROUP);
                groups.add(
                    new ClaimedKafkaGroup(
                        cursor.getGroupKey(),
                        cursor.getLastPublishedSeq(),
                        cursor.getFenceToken(),
                        cursor.getAttemptCount(),
                        rows));
              }
              return groups;
            });

    for (ClaimedKafkaGroup group : claimed) {
      long expectedSeq = group.lastPublishedSeq() + 1L;
      long ackedSeq = group.lastPublishedSeq();
      String failureMessage = null;
      for (IdentityKafkaOutboxJpaEntity row : group.rows()) {
        if (row.getGroupSequence() != expectedSeq) {
          failureMessage =
              "Identity Kafka outbox group_sequence gap detected expected="
                  + expectedSeq
                  + " actual="
                  + row.getGroupSequence();
          break;
        }
        try {
          Map<String, Object> env = new LinkedHashMap<>();
          env.put("eventId", row.getId().toString());
          env.put("eventType", row.getEventType());
          env.put("aggregateId", row.getAggregateId().toString());
          env.put("payload", objectMapper.readTree(row.getPayloadJson()));
          env.put("occurredAt", row.getOccurredAt().toString());
          String targetTopic =
              (row.getTopic() == null || row.getTopic().isBlank()) ? eventsTopic : row.getTopic();
          kafkaTemplate
              .send(targetTopic, row.getPartitionKey(), objectMapper.writeValueAsString(env))
              .get(KAFKA_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
          ackedSeq = row.getGroupSequence();
          expectedSeq++;
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          failureMessage = "Interrupted during Kafka publish";
          break;
        } catch (JsonProcessingException
            | ExecutionException
            | TimeoutException
            | RuntimeException ex) {
          failureMessage =
              ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
          LOGGER.warn(
              "Identity Kafka outbox relay error group={} id={} seq={}: {}",
              group.groupKey(),
              row.getId(),
              row.getGroupSequence(),
              failureMessage);
          break;
        }
      }
      final long finalAckedSeq = ackedSeq;
      final String finalError = failureMessage;
      Instant finishNow = clock.instant();
      transactions.run(
          () -> {
            if (finalAckedSeq > group.lastPublishedSeq()) {
              kafkaOutboxRepository.markPublishedUpTo(group.groupKey(), finalAckedSeq, finishNow);
            }
            if (finalError == null) {
              kafkaCursorRepository.completeGroupBatch(
                  group.groupKey(), group.fenceToken(), finalAckedSeq, finishNow);
            } else {
              Instant nextAt = finishNow.plus(computeBackoff(group.attemptCount() + 1));
              kafkaCursorRepository.recordGroupFailure(
                  group.groupKey(),
                  group.fenceToken(),
                  finalAckedSeq,
                  nextAt,
                  truncate(finalError, 512),
                  MAX_OUTBOX_ATTEMPTS);
            }
          });
    }
  }

  public void pruneKafkaOutbox() {
    if (tryAcquireOrRenewLease(LEASE_KAFKA_PRUNE).isEmpty()) {
      return;
    }
    Instant cutoff = clock.instant().minus(KAFKA_RETENTION);
    int deleted =
        transactions.execute(
            () ->
                kafkaRelayEnabled
                    ? kafkaOutboxRepository.pruneRelayedBefore(cutoff)
                    : kafkaOutboxRepository.pruneCdcBefore(cutoff));
    if (deleted > 0) {
      LOGGER.info("Pruned {} expired identity kafka_outbox_events rows", deleted);
    }
  }

  private OptionalLong tryAcquireOrRenewLease(String leaseName) {
    Instant now = clock.instant();
    return transactions.execute(
        () -> {
          Optional<IdentitySchedulerLeaseJpaEntity> existing =
              leaseRepository.findByLeaseNameForUpdate(leaseName);
          if (existing.isEmpty()) {
            leaseRepository.saveAndFlush(
                new IdentitySchedulerLeaseJpaEntity(
                    leaseName, instanceId, now.plusSeconds(LEASE_SECONDS), now, 1L));
            return OptionalLong.of(1L);
          }
          IdentitySchedulerLeaseJpaEntity lease = existing.get();
          if (instanceId.equals(lease.getOwnerId()) || !lease.getExpiresAt().isAfter(now)) {
            long fence = lease.renew(instanceId, now.plusSeconds(LEASE_SECONDS), now);
            leaseRepository.saveAndFlush(lease);
            return OptionalLong.of(fence);
          }
          return OptionalLong.empty();
        });
  }

  private static Duration computeBackoff(int attempts) {
    long millis = Math.min(30_000L, 500L * (1L << Math.min(6, Math.max(0, attempts - 1))));
    return Duration.ofMillis(millis);
  }

  private static String truncate(String raw, int max) {
    if (raw == null) {
      return "";
    }
    return raw.length() <= max ? raw : raw.substring(0, max);
  }
}
