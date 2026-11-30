package ticketing.ticketing.modules.ticket.infrastructure.crypto;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.application.models.SignedQrCredential;
import ticketing.ticketing.modules.ticket.application.models.VerifiedQrCredential;
import ticketing.ticketing.modules.ticket.application.ports.outbound.QrCredentialSignerPort;

/**
 * ADR-07 ES256 (ECDSA P-256 / secp256r1) compact JWS signer & verifier for ticket QR credentials.
 * Uses deterministic keyId header ("kid") for key-rotation support.
 */
public final class Es256QrCredentialSigner implements QrCredentialSignerPort {
  private static final Base64.Encoder B64_ENC = Base64.getUrlEncoder().withoutPadding();
  private static final Base64.Decoder B64_DEC = Base64.getUrlDecoder();

  private final String keyId;
  private final KeyPair keyPair;
  private final ObjectMapper objectMapper;

  public Es256QrCredentialSigner(String keyId, ObjectMapper objectMapper) {
    this.keyId = Objects.requireNonNull(keyId, "keyId required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.keyPair = generateP256KeyPair();
  }

  @Override
  public SignedQrCredential signCredential(
      UUID ticketId, UUID bookingId, UUID performanceId, UUID categoryId, int credentialVersion) {
    try {
      String headerJson = "{\"alg\":\"ES256\",\"typ\":\"TKT+JWT\",\"kid\":\"" + keyId + "\"}";
      Map<String, Object> claims = new LinkedHashMap<>();
      claims.put("tid", ticketId.toString());
      claims.put("bid", bookingId.toString());
      claims.put("pid", performanceId.toString());
      claims.put("cid", categoryId.toString());
      claims.put("ver", credentialVersion);

      String encodedHeader = B64_ENC.encodeToString(headerJson.getBytes(StandardCharsets.UTF_8));
      String encodedPayload = B64_ENC.encodeToString(objectMapper.writeValueAsBytes(claims));
      String signingInput = encodedHeader + "." + encodedPayload;

      Signature sig = Signature.getInstance("SHA256withECDSAinP1363Format");
      sig.initSign(keyPair.getPrivate());
      sig.update(signingInput.getBytes(StandardCharsets.US_ASCII));
      String encodedSig = B64_ENC.encodeToString(sig.sign());
      return new SignedQrCredential(keyId, signingInput + "." + encodedSig);
    } catch (GeneralSecurityException | JsonProcessingException ex) {
      throw new IllegalStateException("Failed to sign ES256 QR credential", ex);
    }
  }

  @Override
  public Optional<VerifiedQrCredential> verifyCredential(String compactJws) {
    if (compactJws == null || compactJws.isBlank()) {
      return Optional.empty();
    }
    String[] parts = compactJws.split("\\.");
    if (parts.length != 3) {
      return Optional.empty();
    }
    try {
      byte[] headerBytes = B64_DEC.decode(parts[0]);
      JsonNode header = objectMapper.readTree(headerBytes);
      if (!"ES256".equals(header.path("alg").asText())) {
        return Optional.empty();
      }
      String kid = header.path("kid").asText("");
      if (!keyId.equals(kid)) {
        return Optional.empty();
      }
      byte[] signatureBytes = B64_DEC.decode(parts[2]);
      Signature verifier = Signature.getInstance("SHA256withECDSAinP1363Format");
      verifier.initVerify(keyPair.getPublic());
      verifier.update((parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII));
      if (!verifier.verify(signatureBytes)) {
        return Optional.empty();
      }
      JsonNode payload = objectMapper.readTree(B64_DEC.decode(parts[1]));
      return Optional.of(
          new VerifiedQrCredential(
              UUID.fromString(payload.path("tid").asText()),
              UUID.fromString(payload.path("bid").asText()),
              UUID.fromString(payload.path("pid").asText()),
              UUID.fromString(payload.path("cid").asText()),
              payload.path("ver").asInt(),
              kid));
    } catch (GeneralSecurityException | IOException | IllegalArgumentException ex) {
      return Optional.empty();
    }
  }

  private static KeyPair generateP256KeyPair() {
    try {
      KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
      gen.initialize(new ECGenParameterSpec("secp256r1"));
      return gen.generateKeyPair();
    } catch (GeneralSecurityException ex) {
      throw new IllegalStateException("EC P-256 key generation failed", ex);
    }
  }
}
