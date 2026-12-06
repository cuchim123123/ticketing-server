package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataWebhookInboxRepository
    extends JpaRepository<ProviderWebhookInboxJpaEntity, UUID> {
  boolean existsByProviderCodeAndProviderEventId(String providerCode, String providerEventId);

  @Modifying
  @Query(
      value =
          "INSERT INTO provider_webhook_inbox "
              + "(id, provider_code, provider_event_id, signature_verified, payload_json, received_at, processed_at) "
              + "VALUES (:id, :providerCode, :providerEventId, :verified, :payloadJson, :now, :now) "
              + "ON CONFLICT (provider_code, provider_event_id) DO NOTHING",
      nativeQuery = true)
  int insertIgnore(
      @Param("id") UUID id,
      @Param("providerCode") String providerCode,
      @Param("providerEventId") String providerEventId,
      @Param("verified") boolean verified,
      @Param("payloadJson") String payloadJson,
      @Param("now") Instant now);
}
