package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataAdmissionInboxRepository
    extends JpaRepository<AdmissionInboxJpaEntity, UUID> {
  @Modifying
  @Query(
      value =
          "INSERT INTO inbox_events (message_id, producer, operation_id, message_type, processed_at) "
              + "VALUES (:messageId, :producer, :operationId, :messageType, :processedAt) "
              + "ON CONFLICT (message_id) DO NOTHING",
      nativeQuery = true)
  int insertIgnore(
      @Param("messageId") UUID messageId,
      @Param("producer") String producer,
      @Param("operationId") UUID operationId,
      @Param("messageType") String messageType,
      @Param("processedAt") Instant processedAt);
}
