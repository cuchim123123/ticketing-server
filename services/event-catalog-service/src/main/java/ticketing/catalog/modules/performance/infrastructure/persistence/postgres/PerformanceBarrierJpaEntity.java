package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

@Entity
@Table(name = "performance_barriers")
@IdClass(PerformanceBarrierJpaEntity.BarrierKey.class)
public class PerformanceBarrierJpaEntity {
  @Id
  @Column(name = "performance_id", nullable = false)
  private UUID performanceId;

  @Id
  @Column(name = "barrier_type", nullable = false, length = 32)
  private String barrierType;

  @Id
  @Column(name = "participant", nullable = false, length = 64)
  private String participant;

  @Column(name = "operation_id", nullable = false)
  private UUID operationId;

  @Column(name = "sealed_reservation_count", nullable = false)
  private int sealedReservationCount;

  @Column(name = "sealed_reservation_ids_json", columnDefinition = "TEXT")
  private String sealedReservationIdsJson;

  @Column(name = "acknowledged_at", nullable = false)
  private Instant acknowledgedAt;

  protected PerformanceBarrierJpaEntity() {}

  public PerformanceBarrierJpaEntity(
      UUID performanceId,
      String barrierType,
      String participant,
      UUID operationId,
      int sealedReservationCount,
      String sealedReservationIdsJson,
      Instant acknowledgedAt) {
    this.performanceId = performanceId;
    this.barrierType = barrierType;
    this.participant = participant;
    this.operationId = operationId;
    this.sealedReservationCount = sealedReservationCount;
    this.sealedReservationIdsJson = sealedReservationIdsJson;
    this.acknowledgedAt = acknowledgedAt;
  }

  public String getParticipant() {
    return participant;
  }

  public int getSealedReservationCount() {
    return sealedReservationCount;
  }

  public String getSealedReservationIdsJson() {
    return sealedReservationIdsJson;
  }

  public static final class BarrierKey implements Serializable {
    private static final long serialVersionUID = 1L;
    private UUID performanceId;
    private String barrierType;
    private String participant;

    public BarrierKey() {}

    public BarrierKey(UUID performanceId, String barrierType, String participant) {
      this.performanceId = performanceId;
      this.barrierType = barrierType;
      this.participant = participant;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof BarrierKey key)) {
        return false;
      }
      return Objects.equals(performanceId, key.performanceId)
          && Objects.equals(barrierType, key.barrierType)
          && Objects.equals(participant, key.participant);
    }

    @Override
    public int hashCode() {
      return Objects.hash(performanceId, barrierType, participant);
    }
  }
}
