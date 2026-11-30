package ticketing.identity.modules.account.domain.valueobjects;

import ticketing.identity.modules.account.domain.exceptions.IdentityDomainException;

public record DisplayName(String value) {
  private static final int MAX_LENGTH = 120;

  public DisplayName {
    if (value == null) {
      throw new IdentityDomainException("Display name is required");
    }
    String trimmed = value.trim();
    if (trimmed.isEmpty() || trimmed.length() > MAX_LENGTH) {
      throw new IdentityDomainException("Display name must be between 1 and 120 characters");
    }
    value = trimmed;
  }
}
