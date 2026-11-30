package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataWebhookInboxRepository
    extends JpaRepository<ProviderWebhookInboxJpaEntity, UUID> {
  boolean existsByProviderCodeAndProviderEventId(String providerCode, String providerEventId);
}
