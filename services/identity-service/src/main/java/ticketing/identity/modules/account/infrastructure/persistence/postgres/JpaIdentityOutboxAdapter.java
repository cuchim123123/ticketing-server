package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;
import ticketing.identity.modules.account.application.ports.outbound.IdentityOutboxPort;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;

public class JpaIdentityOutboxAdapter implements IdentityOutboxPort {
  private static final String CANONICAL_IDENTITY_TOPIC = "ticketing.identity.events.v1";

  private final SpringDataIdentityKafkaOutboxRepository kafkaOutboxRepository;
  private final SpringDataIdentityKafkaOutboxCursorRepository kafkaCursorRepository;

  public JpaIdentityOutboxAdapter(
      SpringDataIdentityKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataIdentityKafkaOutboxCursorRepository kafkaCursorRepository) {
    this.kafkaOutboxRepository =
        Objects.requireNonNull(kafkaOutboxRepository, "kafkaOutboxRepository must not be null");
    this.kafkaCursorRepository =
        Objects.requireNonNull(kafkaCursorRepository, "kafkaCursorRepository must not be null");
  }

  @Override
  public void recordUserRegistered(User user, Instant occurredAt) {
    enqueueUserEvent(user, "UserRegistered", occurredAt);
  }

  @Override
  public void recordUserAccessChanged(User user, Instant occurredAt) {
    enqueueUserEvent(user, "UserAccessChanged", occurredAt);
  }

  @Override
  public void recordUserSuspended(User user, Instant occurredAt) {
    enqueueUserEvent(user, "UserSuspended", occurredAt);
  }

  private void enqueueUserEvent(User user, String eventType, Instant occurredAt) {
    String rolesJson =
        user.roles().stream()
            .map(RoleCode::name)
            .sorted()
            .map(code -> "\"" + code + "\"")
            .collect(Collectors.joining(",", "[", "]"));
    String partitionKey = user.id().value().toString();
    long seq = kafkaCursorRepository.allocateNextSequence(partitionKey, occurredAt);
    UUID outboxId = UuidGenerator.nextUuidV7();
    String payload =
        "{\"eventType\":\""
            + eventType
            + "\",\"outboxEventId\":\""
            + outboxId
            + "\",\"userId\":\""
            + user.id().value()
            + "\",\"status\":\""
            + user.status().name()
            + "\",\"roles\":"
            + rolesJson
            + ",\"eligibilityVersion\":"
            + user.eligibilityVersion()
            + ",\"occurredAt\":\""
            + occurredAt
            + "\"}";
    kafkaOutboxRepository.saveAndFlush(
        new IdentityKafkaOutboxJpaEntity(
            outboxId,
            "User",
            user.id().value(),
            user.eligibilityVersion(),
            eventType,
            CANONICAL_IDENTITY_TOPIC,
            partitionKey,
            seq,
            outboxId,
            outboxId,
            payload,
            occurredAt));
  }
}
