package ticketing.catalog.modules.performance.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record CategoryId(UUID value) {
  public CategoryId {
    Objects.requireNonNull(value, "categoryId must not be null");
  }
}
