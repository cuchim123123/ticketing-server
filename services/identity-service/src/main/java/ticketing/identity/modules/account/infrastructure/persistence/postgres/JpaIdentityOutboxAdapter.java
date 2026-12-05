package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;
import ticketing.identity.modules.account.application.ports.outbound.IdentityOutboxPort;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;

public class JpaIdentityOutboxAdapter implements IdentityOutboxPort {
  private final SpringDataIdentityOutboxRepository repository;

  public JpaIdentityOutboxAdapter(SpringDataIdentityOutboxRepository repository) {
    this.repository = Objects.requireNonNull(repository, "repository must not be null");
  }

  @Override
  public void recordUserRegistered(User user, Instant occurredAt) {
    String rolesJson =
        user.roles().stream()
            .map(RoleCode::name)
            .sorted()
            .map(code -> "\"" + code + "\"")
            .collect(Collectors.joining(",", "[", "]"));
    String payload =
        "{\"userId\":\""
            + user.id().value()
            + "\",\"status\":\""
            + user.status().name()
            + "\",\"roles\":"
            + rolesJson
            + ",\"eligibilityVersion\":"
            + user.eligibilityVersion()
            + "}";
    repository.saveAndFlush(
        new IdentityOutboxJpaEntity(
            UUID.randomUUID(),
            user.id().value(),
            user.eligibilityVersion(),
            "UserRegistered",
            1,
            payload,
            occurredAt));
  }

  @Override
  public void recordUserAccessChanged(User user, Instant occurredAt) {
    String rolesJson =
        user.roles().stream()
            .map(RoleCode::name)
            .sorted()
            .map(code -> "\"" + code + "\"")
            .collect(Collectors.joining(",", "[", "]"));
    String payload =
        "{\"userId\":\""
            + user.id().value()
            + "\",\"status\":\""
            + user.status().name()
            + "\",\"roles\":"
            + rolesJson
            + ",\"eligibilityVersion\":"
            + user.eligibilityVersion()
            + "}";
    repository.saveAndFlush(
        new IdentityOutboxJpaEntity(
            UUID.randomUUID(),
            user.id().value(),
            user.eligibilityVersion(),
            "UserAccessChanged",
            1,
            payload,
            occurredAt));
  }
}
