package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataClosureTombstoneRepository
    extends JpaRepository<PaymentClosureTombstoneJpaEntity, UUID> {}
