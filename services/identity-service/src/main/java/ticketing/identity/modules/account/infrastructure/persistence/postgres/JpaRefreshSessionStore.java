package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.transaction.annotation.Transactional;
import ticketing.identity.modules.account.application.ports.outbound.RefreshSessionStore;
import ticketing.identity.modules.account.domain.valueobjects.UserId;

public class JpaRefreshSessionStore implements RefreshSessionStore {
  private static final int TOKEN_BYTES = 32;

  private final SpringDataRefreshSessionRepository repository;
  private final Duration refreshTtl;
  private final SecureRandom secureRandom = new SecureRandom();

  public JpaRefreshSessionStore(
      SpringDataRefreshSessionRepository repository, Duration refreshTtl) {
    this.repository = Objects.requireNonNull(repository, "repository must not be null");
    this.refreshTtl = Objects.requireNonNull(refreshTtl, "refreshTtl must not be null");
  }

  @Override
  @Transactional
  public String issueRefreshToken(UserId userId, Instant now) {
    String rawToken = generateOpaqueToken();
    repository.saveAndFlush(
        new RefreshSessionJpaEntity(
            UUID.randomUUID(), userId.value(), sha256Hex(rawToken), now.plus(refreshTtl), now));
    return rawToken;
  }

  @Override
  @Transactional
  public Optional<RotatedSession> rotate(String rawRefreshToken, Instant now) {
    Optional<RefreshSessionJpaEntity> existingOpt =
        repository.findByTokenHash(sha256Hex(rawRefreshToken));
    if (existingOpt.isEmpty()) {
      return Optional.empty();
    }
    RefreshSessionJpaEntity existing = existingOpt.get();
    if (existing.getRevokedAt() != null || !existing.getExpiresAt().isAfter(now)) {
      return Optional.empty();
    }
    existing.revoke(now);
    repository.saveAndFlush(existing);

    UserId userId = new UserId(existing.getUserId());
    String replacement = issueRefreshToken(userId, now);
    return Optional.of(new RotatedSession(userId, replacement));
  }

  @Override
  @Transactional
  public void revoke(String rawRefreshToken, Instant now) {
    repository
        .findByTokenHash(sha256Hex(rawRefreshToken))
        .ifPresent(
            session -> {
              if (session.getRevokedAt() == null) {
                session.revoke(now);
                repository.saveAndFlush(session);
              }
            });
  }

  private String generateOpaqueToken() {
    byte[] bytes = new byte[TOKEN_BYTES];
    secureRandom.nextBytes(bytes);
    return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
  }

  private static String sha256Hex(String value) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException ex) {
      throw new IllegalStateException("SHA-256 unavailable", ex);
    }
  }
}
