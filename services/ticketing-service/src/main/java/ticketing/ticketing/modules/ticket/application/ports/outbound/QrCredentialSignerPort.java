package ticketing.ticketing.modules.ticket.application.ports.outbound;

import java.util.Optional;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.application.models.SignedQrCredential;
import ticketing.ticketing.modules.ticket.application.models.VerifiedQrCredential;

/**
 * ADR-07 ES256 (ECDSA P-256) compact JWS signer & verifier for ticket QR credentials. Invoked
 * strictly OUTSIDE relational database transactions.
 */
public interface QrCredentialSignerPort {
  SignedQrCredential signCredential(
      UUID ticketId, UUID bookingId, UUID performanceId, UUID categoryId, int credentialVersion);

  Optional<VerifiedQrCredential> verifyCredential(String compactJws);
}
