package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataPerformanceBarrierRepository
    extends JpaRepository<PerformanceBarrierJpaEntity, PerformanceBarrierJpaEntity.BarrierKey> {
  List<PerformanceBarrierJpaEntity> findByPerformanceIdAndBarrierType(
      UUID performanceId, String barrierType);
}
