package ticketing.projection.modules.readmodel.application.ports.outbound;

import java.time.Instant;
import java.util.Optional;
import ticketing.projection.modules.readmodel.domain.valueobjects.PublicSnapshotDocument;

/**
 * Generation-fenced public snapshot store (S3 If-Match + CloudFront purge production target).
 * Guarantees stale publishers can NEVER regress a newer visible generation and PUBLIC -> RESTRICTED
 * tombstones permanently block stale public resurrection (O-11).
 */
public interface PublicSnapshotStorePort {
  boolean publishWithGenerationFence(
      String snapshotKey, long generation, String payloadJson, Instant publishedAt);

  boolean purgeWithPrivacyTombstone(String snapshotKey, long generation, Instant purgedAt);

  Optional<PublicSnapshotDocument> findSnapshot(String snapshotKey);
}
