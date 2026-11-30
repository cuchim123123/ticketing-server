package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import ticketing.identity.modules.account.application.models.UserSummary;
import ticketing.identity.modules.account.application.ports.outbound.AccountReadPort;

public final class JpaAccountReadDao implements AccountReadPort {
  private final SpringDataAccountReadOperations readOps;

  public JpaAccountReadDao(SpringDataAccountReadOperations readOps) {
    this.readOps = Objects.requireNonNull(readOps, "readOps required");
  }

  @Override
  public Optional<UserSummary> findSummaryById(UUID userId) {
    List<Object[]> rows = readOps.findUserRowById(userId);
    if (rows.isEmpty()) {
      return Optional.empty();
    }
    Object[] row = rows.getFirst();
    Set<String> roles =
        readOps.findRoleCodesByUserId(userId).stream()
            .map(r -> String.valueOf(r[1]))
            .collect(Collectors.toSet());
    return Optional.of(toSummary(row, roles));
  }

  @Override
  public List<UserSummary> listAllSummaries() {
    Map<UUID, Set<String>> rolesByUser = new HashMap<>();
    for (Object[] pair : readOps.findAllUserRoleCodes()) {
      UUID uid = UUID.fromString(String.valueOf(pair[0]));
      rolesByUser.computeIfAbsent(uid, ignored -> new HashSet<>()).add(String.valueOf(pair[1]));
    }
    return readOps.findAllUserRows().stream()
        .map(
            row -> {
              UUID uid = UUID.fromString(String.valueOf(row[0]));
              return toSummary(row, rolesByUser.getOrDefault(uid, Set.of()));
            })
        .toList();
  }

  @Override
  public Set<UUID> findActiveGroupIdsByUserId(UUID userId) {
    return readOps.findActiveGroupIdsByUserId(userId).stream()
        .map(UUID::fromString)
        .collect(Collectors.toSet());
  }

  private static UserSummary toSummary(Object[] row, Set<String> roles) {
    return new UserSummary(
        UUID.fromString(String.valueOf(row[0])),
        String.valueOf(row[1]),
        String.valueOf(row[2]),
        String.valueOf(row[3]),
        roles,
        ((Number) row[4]).longValue());
  }
}
