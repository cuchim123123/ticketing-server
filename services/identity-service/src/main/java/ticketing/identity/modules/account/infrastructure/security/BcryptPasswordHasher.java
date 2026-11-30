package ticketing.identity.modules.account.infrastructure.security;

import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import ticketing.identity.modules.account.application.ports.outbound.PasswordHasher;
import ticketing.identity.modules.account.domain.valueobjects.PasswordHash;

public final class BcryptPasswordHasher implements PasswordHasher {
  private final BCryptPasswordEncoder encoder = new BCryptPasswordEncoder(10);

  @Override
  public PasswordHash hash(String rawPassword) {
    return new PasswordHash(encoder.encode(rawPassword));
  }

  @Override
  public boolean matches(String rawPassword, PasswordHash passwordHash) {
    return encoder.matches(rawPassword, passwordHash.value());
  }
}
