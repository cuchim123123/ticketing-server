package ticketing.identity.modules.account.application.ports.outbound;

import ticketing.identity.modules.account.domain.valueobjects.PasswordHash;

public interface PasswordHasher {
  PasswordHash hash(String rawPassword);

  boolean matches(String rawPassword, PasswordHash passwordHash);
}
