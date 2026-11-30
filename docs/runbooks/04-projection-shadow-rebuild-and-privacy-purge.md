# Runbook 04 — Read Projection Shadow Rebuild & Privacy Purge Verification (ADR-08 / O-11)

## Trigger Conditions

- `ProjectionPrivacyPurgeFailed` alert firing (`PUBLIC -> RESTRICTED` visibility barrier failure)
- `ProjectionLagHigh` alert or corrupted MongoDB read view / projection Redis cache loss
- Planned schema migration of materialized catalog/availability/booking views

## Non-Negotiable Safety Rules

1. Write authority (Catalog, Campaign, Inventory, Booking, Ticketing) MUST remain unaffected during any projection outage or rebuild.
2. Stale lower-generation publishers MUST NEVER overwrite a newer generation public snapshot (`GenerationFencedPublicSnapshotStore`).
3. A `PUBLIC -> RESTRICTED` privacy tombstone MUST ALWAYS dominate any delayed `PUBLIC` event during and after rebuild (`O-11`).

## Procedure

### A. Emergency Privacy Purge (`PUBLIC -> RESTRICTED`)
1. Confirm `ApplyCatalogEvent` recorded a durable `RESTRICTED` visibility tombstone for the affected `eventId` / `performanceId`.
2. Verify `GET /api/v1/public/snapshots/catalog` returns `404` or omits the restricted entity immediately.
3. Issue CloudFront invalidation for the prior public snapshot object prefix (acknowledging per `DEP-002` that already-downloaded external copies cannot be recalled, while preventing any future public serving).

### B. Shadow-Generation Rebuild (Zero Downtime)
1. Provision new `shadowGeneration = activeGeneration + 1`.
2. Export authoritative point-in-time snapshot from source services via internal gRPC export APIs (Catalog, Campaign, Inventory availability) into `shadowGeneration`.
3. Replay Kafka delta log from the snapshot boundary forward, applying every `PUBLIC -> RESTRICTED` privacy delta that occurred concurrently during export so no restricted event is resurrected.
4. Call `POST /api/v1/internal/projections/shadow-rebuild` to verify document counts, privacy tombstones, and execute atomic cutover `activeGeneration = shadowGeneration`.
5. Confirm prior-generation stale writes are rejected as `STALE_GENERATION` and projection lag returns below `2s`.
