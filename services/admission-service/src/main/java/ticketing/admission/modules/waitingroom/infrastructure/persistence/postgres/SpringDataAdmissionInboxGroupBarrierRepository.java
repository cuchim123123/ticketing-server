package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataAdmissionInboxGroupBarrierRepository
    extends JpaRepository<AdmissionInboxGroupBarrierJpaEntity, String> {
  @Query(
      value = "SELECT quarantined FROM inbox_group_barriers WHERE group_key = :groupKey",
      nativeQuery = true)
  Boolean isGroupQuarantined(@Param("groupKey") String groupKey);

  @Modifying
  @Query(
      value =
          "INSERT INTO inbox_group_barriers "
              + "(group_key, quarantined, poison_message_id, command_type, reason, quarantined_at) "
              + "VALUES (:groupKey, TRUE, :poisonMessageId, :commandType, :reason, :now) "
              + "ON CONFLICT (group_key) DO UPDATE "
              + "SET quarantined = TRUE, "
              + "    poison_message_id = COALESCE(inbox_group_barriers.poison_message_id, EXCLUDED.poison_message_id), "
              + "    command_type = COALESCE(inbox_group_barriers.command_type, EXCLUDED.command_type), "
              + "    reason = COALESCE(inbox_group_barriers.reason, EXCLUDED.reason), "
              + "    quarantined_at = COALESCE(inbox_group_barriers.quarantined_at, EXCLUDED.quarantined_at)",
      nativeQuery = true)
  int quarantineGroup(
      @Param("groupKey") String groupKey,
      @Param("poisonMessageId") UUID poisonMessageId,
      @Param("commandType") String commandType,
      @Param("reason") String reason,
      @Param("now") Instant now);
}
