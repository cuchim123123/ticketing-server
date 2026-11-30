package ticketing.identity.modules.account.domain.valueobjects;

import ticketing.identity.modules.account.domain.exceptions.IdentityDomainException;

public record PasswordHash(String value) {
  public PasswordHash {
    if (value == null || value.isBlank()) {
      throw new IdentityDomainException("Password hash must not be blank");
    }
  }

  @Override
  public String toString() {
    return "[REDACTED]";
  }
}
