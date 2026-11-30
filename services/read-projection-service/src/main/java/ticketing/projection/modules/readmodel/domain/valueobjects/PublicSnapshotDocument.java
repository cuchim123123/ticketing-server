package ticketing.projection.modules.readmodel.domain.valueobjects;

import java.time.Instant;
import java.util.Objects;

public record PublicSnapshotDocument(
    String snapshotKey,
    long generation,
    String etag,
    String payloadJson,
    boolean purged,
    Instant updatedAt) {
  public PublicSnapshotDocument {
    Objects.requireNonNull(snapshotKey, "snapshotKey required");
    Objects.requireNonNull(etag, "etag required");
    Objects.requireNonNull(payloadJson, "payloadJson required");
    Objects.requireNonNull(updatedAt, "updatedAt required");
  }
}
