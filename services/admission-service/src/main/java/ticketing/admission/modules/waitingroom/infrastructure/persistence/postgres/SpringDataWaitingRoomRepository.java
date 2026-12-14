package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataWaitingRoomRepository extends JpaRepository<WaitingRoomJpaEntity, UUID> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT r FROM WaitingRoomJpaEntity r WHERE r.campaignId = :campaignId")
  Optional<WaitingRoomJpaEntity> findByIdForUpdate(@Param("campaignId") UUID campaignId);

  @Query(
      "SELECT r FROM WaitingRoomJpaEntity r"
          + " WHERE r.status = 'OPEN'"
          + " AND r.queueOrderPolicy = 'RANDOMIZED_PREQUEUE_THEN_FIFO'"
          + " AND r.cohortFrozen = false"
          + " AND r.salesStartsAt <= :now")
  List<WaitingRoomJpaEntity> findRoomsReadyToFreeze(@Param("now") Instant now);

  @Query(
      "SELECT r FROM WaitingRoomJpaEntity r"
          + " WHERE r.status IN ('OPEN', 'PAUSED')"
          + " AND r.salesStartsAt <= :now"
          + " AND r.salesEndsAt > :now"
          + " AND (r.queueOrderPolicy = 'FIFO' OR r.cohortFrozen = true)")
  List<WaitingRoomJpaEntity> findRoomsReadyToIssue(@Param("now") Instant now);

  @Query(
      value =
          "SELECT CAST(performance_id AS VARCHAR(36))"
              + " FROM waiting_room_performances WHERE campaign_id = :campaignId",
      nativeQuery = true)
  List<String> findPerformanceIdsByCampaignId(@Param("campaignId") UUID campaignId);

  @Query(
      value =
          "SELECT CAST(campaign_id AS VARCHAR(36))"
              + " FROM waiting_room_performances WHERE performance_id = :performanceId",
      nativeQuery = true)
  List<String> findCampaignIdsByPerformanceId(@Param("performanceId") UUID performanceId);

  @Modifying
  @Query(
      value =
          "INSERT INTO waiting_room_performances (campaign_id, performance_id)"
              + " VALUES (:campaignId, :performanceId)",
      nativeQuery = true)
  void insertRoomPerformance(
      @Param("campaignId") UUID campaignId, @Param("performanceId") UUID performanceId);

  @Query(
      value =
          "UPDATE waiting_rooms SET next_rank = next_rank + 1, updated_at = :now"
              + " WHERE campaign_id = :campaignId RETURNING next_rank",
      nativeQuery = true)
  long allocateNextRankAtomically(@Param("campaignId") UUID campaignId, @Param("now") Instant now);

  @Query(
      value = "SELECT MIN(occurred_at) FROM outbox_events WHERE status = 'PENDING'",
      nativeQuery = true)
  Instant findOldestPendingOutboxAt();
}
