package ticketing.identity.modules.customergroup.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record GroupId(UUID value) {
  public GroupId {
    Objects.requireNonNull(value, "groupId must not be null");
  }
}
