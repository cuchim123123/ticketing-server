package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.util.Set;
import java.util.stream.Collectors;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.DisplayName;
import ticketing.identity.modules.account.domain.valueobjects.Email;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;
import ticketing.identity.modules.account.domain.valueobjects.UserId;
import ticketing.identity.modules.account.domain.valueobjects.UserStatus;

public final class UserPersistenceMapper {
  public User toDomain(UserJpaEntity row) {
    Set<RoleCode> roles =
        row.getRoles().stream()
            .map(role -> RoleCode.valueOf(role.getCode()))
            .collect(Collectors.toSet());
    return User.reconstitute(
        new UserId(row.getId()),
        new Email(row.getNormalizedEmail()),
        new DisplayName(row.getDisplayName()),
        UserStatus.valueOf(row.getStatus()),
        roles,
        row.getEligibilityVersion(),
        row.getVersion(),
        row.getCreatedAt(),
        row.getUpdatedAt());
  }

  public UserJpaEntity toNewEntity(User user, Set<RoleJpaEntity> roleRows) {
    return new UserJpaEntity(
        user.id().value(),
        user.email().value(),
        user.displayName().value(),
        user.status().name(),
        user.eligibilityVersion(),
        user.version(),
        user.createdAt(),
        user.updatedAt(),
        roleRows);
  }
}
