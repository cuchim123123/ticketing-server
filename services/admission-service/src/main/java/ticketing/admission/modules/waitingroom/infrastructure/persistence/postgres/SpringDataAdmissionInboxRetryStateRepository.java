package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataAdmissionInboxRetryStateRepository
    extends JpaRepository<AdmissionInboxRetryStateJpaEntity, UUID> {
  @Query(
      value =
          "INSERT INTO inbox_retry_state (message_id, group_key, attempt_count, last_error, updated_at) "
              + "VALUES (:messageId, :groupKey, 1, :lastError, :now) "
              + "ON CONFLICT (message_id) DO UPDATE "
              + "SET attempt_count = inbox_retry_state.attempt_count + 1, "
              + "    last_error = EXCLUDED.last_error, "
              + "    updated_at = EXCLUDED.updated_at "
              + "RETURNING attempt_count",
      nativeQuery = true)
  int incrementAttempt(
      @Param("messageId") UUID messageId,
      @Param("groupKey") String groupKey,
      @Param("lastError") String lastError,
      @Param("now") Instant now);
}
