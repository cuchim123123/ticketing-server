# Runbook 05 — Asymmetric JWT (RS256/JWKS) & QR Credential (ES256) Key Rotation (SEC-001 / SEC-003)

## Scope

1. **Identity Service RS256 Access-Token Signing Keys** (`GET /.well-known/jwks.json`, `identity-service` is sole private-key holder).
2. **Ticketing Service ES256 (P-256) QR Credential Signing Keys** (`ticketing-service` is sole private-key holder).

## Non-Negotiable Security Rules

- **Zero shared symmetric secrets** across services.
- **Zero downtime overlap window:** Every new public key (`kid`) MUST be published and verified before signing new tokens/credentials, and the retiring public key MUST remain in the verification keyset until every outstanding token/ticket signed by it has expired or been rotated.
- Never log private PEM keys, JWT access tokens, refresh tokens, or raw QR tokens.

## Procedure

### A. Identity RS256 JWKS Rotation
1. **Stage New Key (`T+0`):** Generate a new 2048-bit (or 3072-bit) RSA keypair in AWS Secrets Manager (`.../identity/rs256-signing-key`) with a unique `kid` (e.g. `id-rs256-2026-12`). Publish both old and new public keys in `GET /.well-known/jwks.json` while still signing with the old key.
2. **Verify Propagation (`T+5m`):** Confirm `api-gateway` and all downstream services refresh bounded JWKS caches cleanly (or on unknown `kid` miss).
3. **Cut Over Active Signer (`T+10m`):** Flip active signing `kid` in `identity-service` to the new key. Monitor `401` rate across `api-gateway` and all services (must remain baseline).
4. **Retire Old Public Key (`T + accessTokenTtl + 10m`):** Once maximum access-token TTL (default 15m) plus safety margin has elapsed, remove the old `kid` from JWKS and schedule destruction of the old private key in Secrets Manager.

### B. Ticketing ES256 QR Signing Key Rotation
1. **Stage New P-256 Key (`T+0`):** Add new EC P-256 key (`kid`) to `ticketing-service` verification keyset via Secrets Manager (`.../ticketing/es256-qr-signing-key`).
2. **Cut Over Active Signer:** Configure `ticketing-service` to sign newly issued/rotated QR credentials with the new `kid` while continuing to verify active tickets signed under the prior `kid` during check-in (`RedeemTicket`).
3. **Emergency Compromise Rotation:** If a signing key is compromised, immediately revoke the compromised `kid` from the verifier keyset and invoke credential version bump (`credentialVersion + 1`) on affected active entitlements; holders automatically fetch fresh ES256 credentials via `GET /api/v1/tickets/{ticketId}/credential` (`Cache-Control: no-store, private`).
