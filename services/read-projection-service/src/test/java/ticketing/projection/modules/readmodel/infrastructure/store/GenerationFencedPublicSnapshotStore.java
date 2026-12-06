package ticketing.projection.modules.readmodel.infrastructure.store;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;
import ticketing.projection.modules.readmodel.domain.valueobjects.PublicSnapshotDocument;

/**
 * Generation-fenced public snapshot store enforcing S3 If-Match / monotonic generation semantics:
 * stale writers (generation <= currentGeneration) are ALWAYS rejected, and privacy purges write a
 * durable purged tombstone at generation so delayed older PUBLIC snapshots can never resurrect.
 */
public final class GenerationFencedPublicSnapshotStore implements PublicSnapshotStorePort {
  private final Map<String, PublicSnapshotDocument> documents = new ConcurrentHashMap<>();

  @Override
  public boolean publishWithGenerationFence(
      String snapshotKey, long generation, String payloadJson, Instant publishedAt) {
    final boolean[] accepted = {false};
    documents.compute(
        snapshotKey,
        (key, existing) -> {
          if (existing != null && generation <= existing.generation()) {
            return existing;
          }
          accepted[0] = true;
          return new PublicSnapshotDocument(
              key, generation, "\"gen-" + generation + "\"", payloadJson, false, publishedAt);
        });
    return accepted[0];
  }

  @Override
  public boolean purgeWithPrivacyTombstone(String snapshotKey, long generation, Instant purgedAt) {
    final boolean[] accepted = {false};
    documents.compute(
        snapshotKey,
        (key, existing) -> {
          if (existing != null && generation < existing.generation()) {
            return existing;
          }
          accepted[0] = true;
          return new PublicSnapshotDocument(
              key, generation, "\"purged-" + generation + "\"", "{}", true, purgedAt);
        });
    return accepted[0];
  }

  @Override
  public Optional<PublicSnapshotDocument> findSnapshot(String snapshotKey) {
    return Optional.ofNullable(documents.get(snapshotKey));
  }
}
