# Runbook 04 — Projection Shadow Rebuild & `PUBLIC -> RESTRICTED` Privacy Purge (`ADR-010`)

## Trigger Conditions

- `ProjectionPrivacyPurgeFailed` (`increase(ticketing_projection_privacy_purge_failures_total[5m]) > 0`)
- `ProjectionLagHigh` (`histogram_quantile(0.95, rate(ticketing_projection_lag_seconds_bucket[5m])) > 10`)
- MongoDB read-model divergence or post-outage rebuild requirement

## Procedure

1. **Verify Live Public Catalog Snapshot & ETag:**
   ```bash
   curl -i -fsS "http://<gateway-host>:8080/api/v1/public/catalog-snapshot"
   ```
2. **Execute Generation-Fenced Shadow Rebuild (`POST /api/v1/internal/projections/rebuild`):**
   `ExecuteShadowRebuildHandler` builds `nextShadowGeneration` from authoritative baseline events/campaigns + concurrent delta replay, enforces all privacy tombstones (`projection_privacy_tombstones`), preserves booking & availability collections, atomically cuts over `activeGeneration`, and publishes the new generation-fenced S3 snapshot + Redis cache entry.
   ```bash
   curl -fsS -X POST -H "Authorization: Bearer $INTERNAL_JWT" \
     -H "Content-Type: application/json" \
     -d '{"baselineEvents":[...],"baselineCampaigns":[...],"concurrentDeltaCampaigns":[...]}' \
     "http://<projection-host>:8089/api/v1/internal/projections/rebuild"
   ```
3. **Force Emergency `PUBLIC -> RESTRICTED` Privacy Purge for a Campaign:**
   ```bash
   curl -fsS -X POST -H "Authorization: Bearer $INTERNAL_JWT" \
     -H "Content-Type: application/json" \
     -d '{"eventId":"<uuid>","campaignId":"<campaignId>","catalogEventId":"<eventId>","name":"<name>","visibility":"RESTRICTED","status":"ACTIVE","revision":<nextRevision>}' \
     "http://<projection-host>:8089/api/v1/internal/projections/events/campaign"
   ```
4. **Verify Privacy Tombstone in MongoDB, S3, and Public Snapshot:**
   ```bash
   aws s3 ls "s3://$PROJECTION_SNAPSHOT_BUCKET/tombstones/campaign/<campaignId>.json"
   curl -fsS "http://<gateway-host>:8080/api/v1/public/catalog-snapshot" | grep -c "<campaignId>" # MUST be 0
   ```
   In AWS production (CloudFront enabled), issue a CloudFront invalidation for `/api/v1/public/catalog-snapshot` and `/snapshots/campaign/<campaignId>.json`.
