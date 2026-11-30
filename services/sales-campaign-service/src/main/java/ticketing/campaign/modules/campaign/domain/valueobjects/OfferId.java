package ticketing.campaign.modules.campaign.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record OfferId(UUID value) {
  public OfferId {
    Objects.requireNonNull(value, "offerId must not be null");
  }
}
