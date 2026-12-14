package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataRefreshSessionRepository
    extends JpaRepository<RefreshSessionJpaEntity, UUID> {
  Optional<RefreshSessionJpaEntity> findByTokenHash(String tokenHash);

  @Modifying
  @Query(
      value =
          "UPDATE refresh_sessions SET revoked_at = :now, replaced_by_session_id = :replacementId"
              + " WHERE id = :id AND revoked_at IS NULL AND expires_at > :now",
      nativeQuery = true)
  int rotateIfActive(
      @Param("id") UUID id, @Param("replacementId") UUID replacementId, @Param("now") Instant now);

  @Modifying
  @Query(
      value =
          "UPDATE refresh_sessions SET revoked_at = :now"
              + " WHERE id = :id AND revoked_at IS NULL",
      nativeQuery = true)
  int revokeSingleIfActive(@Param("id") UUID id, @Param("now") Instant now);

  @Modifying
  @Query(
      value =
          "UPDATE refresh_sessions SET revoked_at = :now"
              + " WHERE session_family_id = :familyId AND revoked_at IS NULL",
      nativeQuery = true)
  int revokeFamily(@Param("familyId") UUID familyId, @Param("now") Instant now);

  @Modifying
  @Query(
      value =
          "UPDATE refresh_sessions SET revoked_at = :now"
              + " WHERE user_id = :userId AND revoked_at IS NULL",
      nativeQuery = true)
  int revokeAllForUser(@Param("userId") UUID userId, @Param("now") Instant now);
}
