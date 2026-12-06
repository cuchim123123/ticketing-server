# Runbook 05 — RS256 JWT/JWKS & ES256 QR/Admission Signing Key Rotation (`ADR-006` / `ADR-008`)

## Scope

Zero-downtime rotation of:
1. **Identity RS256 Access/Lease Signing Keys** (`JWT_KEY_ID`, `JWT_PRIVATE_KEY_PEM`, `JWT_PUBLIC_KEY_PEM`, `JWT_VERIFICATION_PUBLIC_KEYS_PEM`)
2. **Ticketing ES256 QR Credential Signing Keys** (`TICKETING_QR_KEY_ID`, `TICKETING_QR_PRIVATE_KEY_PEM`, `TICKETING_QR_PUBLIC_KEY_PEM`, `TICKETING_QR_VERIFICATION_PUBLIC_KEYS_PEM`)
3. **Admission ES256 Grant Evidence Signing Keys** (`ADMISSION_SIGNING_KEY_ID`, `ADMISSION_SIGNING_PRIVATE_KEY_PEM`, `ADMISSION_SIGNING_PUBLIC_KEY_PEM`, `ADMISSION_SIGNING_VERIFICATION_PUBLIC_KEYS_PEM`)

## Zero-Downtime 3-Phase Rotation Procedure

### Phase 1 — Publish New Public Key (Dual-Verify Window)
1. Generate a new persistent keypair (`RSA-2048` for Identity, `EC P-256` for Ticketing/Admission) with a distinct `kid` (e.g., `identity-rsa-v2`, `ticketing-qr-v2`) in AWS Secrets Manager / KMS.
2. Add the new public key to `*_VERIFICATION_PUBLIC_KEYS_PEM` (map of `kid -> PEM`) while keeping the active signing key on `v1`.
3. Roll `identity-service` and verify `GET /.well-known/jwks.json` publishes **both** `v1` and `v2`:
   ```bash
   curl -fsS "http://<gateway-host>:8080/.well-known/jwks.json"
   ```
4. Wait `>= 60s` so all 9 downstream `RsaJwtVerifier` coalesced JWKS caches refresh cleanly.

### Phase 2 — Cut Over Active Signing `kid` (`v1 -> v2`)
1. Update `JWT_KEY_ID` / `TICKETING_QR_KEY_ID` / `ADMISSION_SIGNING_KEY_ID` and `*_PRIVATE_KEY_PEM` to `v2`, keeping `v1` public key in `*_VERIFICATION_PUBLIC_KEYS_PEM`.
2. Rolling-deploy the signing service. Newly minted tokens/QRs carry `kid=v2`; all existing `v1` QR credentials remain valid at `/api/v1/gate/check-in` across restarts and replicas.

### Phase 3 — Retire `v1` After Expiry Horizon
1. **Identity RS256:** Wait `>= accessTokenTtl + clockSkew` (default 16 minutes), then remove `v1` from Secrets Manager / JWKS. Downstream verifiers automatically evict removed `kid`s on next TTL snapshot replacement (`ISS-022`).
2. **Ticketing ES256:** Retain `v1` in `TICKETING_QR_VERIFICATION_PUBLIC_KEYS_PEM` until all performances with `v1`-signed tickets pass `checkInClosesAt` (`K`).
3. **Emergency Compromise Revocation:** Skip Phase 3 wait, remove compromised `kid` immediately, rolling-restart affected services, and force re-issuance/re-authentication.
