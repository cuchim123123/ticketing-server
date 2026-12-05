package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.util.Collection;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataGrantBindingRepository
    extends JpaRepository<GrantBindingJpaEntity, UUID> {
  Optional<GrantBindingJpaEntity> findFirstByGrantIdAndStatusIn(
      UUID grantId, Collection<String> statuses);

  Optional<GrantBindingJpaEntity> findByGrantIdAndBindingGeneration(
      UUID grantId, long bindingGeneration);

  Optional<GrantBindingJpaEntity> findFirstByGrantIdOrderByBindingGenerationDesc(UUID grantId);

  @Query(
      "SELECT COALESCE(MAX(b.bindingGeneration), 0) FROM GrantBindingJpaEntity b WHERE b.grantId = :grantId")
  long findMaxBindingGeneration(@Param("grantId") UUID grantId);
}
