package ticketing.identity.modules.account.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record UserId(UUID value) {
  public UserId {
    Objects.requireNonNull(value, "userId must not be null");
  }
}
