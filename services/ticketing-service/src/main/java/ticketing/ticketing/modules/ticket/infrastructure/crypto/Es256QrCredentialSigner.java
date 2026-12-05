package ticketing.ticketing.modules.ticket.infrastructure.crypto;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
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
 * ADR-07 / ISS-010 Persistent, shared, multi-kid rotatable ES256 (ECDSA P-256 / secp256r1) compact
 * JWS signer & verifier for ticket QR credentials. Fails fast on startup if persistent PEM keys are
 * absent unless {@code allowEphemeralKey=true} (test profile only). Supports verifying credentials
 * signed by retiring keys during rotation via {@code verificationPublicKeysPem}.
 */
public final class Es256QrCredentialSigner implements QrCredentialSignerPort {
  private static final Base64.Encoder B64_ENC = Base64.getUrlEncoder().withoutPadding();
  private static final Base64.Decoder B64_DEC = Base64.getUrlDecoder();

  private final String activeKeyId;
  private final PrivateKey activePrivateKey;
  private final Map<String, PublicKey> verificationKeys;
  private final ObjectMapper objectMapper;

  public Es256QrCredentialSigner(String keyId, ObjectMapper objectMapper) {
    this(keyId, "", "", Map.of(), true, objectMapper);
  }

  public Es256QrCredentialSigner(
      String activeKeyId,
      String privateKeyPem,
      String publicKeyPem,
      Map<String, String> verificationPublicKeysPem,
      boolean allowEphemeralKey,
      ObjectMapper objectMapper) {
    this.activeKeyId = Objects.requireNonNull(activeKeyId, "activeKeyId required");
    if (this.activeKeyId.isBlank()) {
      throw new IllegalArgumentException("activeKeyId must not be blank");
    }
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();

    Map<String, PublicKey> keys = new LinkedHashMap<>();
    if (verificationPublicKeysPem != null) {
      for (Map.Entry<String, String> entry : verificationPublicKeysPem.entrySet()) {
        if (entry.getKey() != null
            && !entry.getKey().isBlank()
            && entry.getValue() != null
            && !entry.getValue().isBlank()) {
          keys.put(entry.getKey().trim(), parseEcPublicKey(entry.getValue()));
        }
      }
    }

    boolean hasPrivate = privateKeyPem != null && !privateKeyPem.isBlank();
    boolean hasPublic = publicKeyPem != null && !publicKeyPem.isBlank();
    if (hasPrivate && hasPublic) {
      this.activePrivateKey = parseEcPrivateKey(privateKeyPem);
      PublicKey activePub = parseEcPublicKey(publicKeyPem);
      keys.put(this.activeKeyId, activePub);
    } else if (hasPrivate || hasPublic) {
      throw new IllegalStateException(
          "Both TICKETING_QR_PRIVATE_KEY_PEM and TICKETING_QR_PUBLIC_KEY_PEM must be configured"
              + " together");
    } else if (allowEphemeralKey) {
      KeyPair ephemeral = generateP256KeyPair();
      this.activePrivateKey = ephemeral.getPrivate();
      keys.put(this.activeKeyId, ephemeral.getPublic());
    } else {
      throw new IllegalStateException(
          "Persistent ES256 QR signing keys (TICKETING_QR_PRIVATE_KEY_PEM /"
              + " TICKETING_QR_PUBLIC_KEY_PEM) are required outside test profile");
    }
    this.verificationKeys = Map.copyOf(keys);
  }

  @Override
  public SignedQrCredential signCredential(
      UUID ticketId, UUID bookingId, UUID performanceId, UUID categoryId, int credentialVersion) {
    try {
      String headerJson = "{\"alg\":\"ES256\",\"typ\":\"TKT+JWT\",\"kid\":\"" + activeKeyId + "\"}";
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
      sig.initSign(activePrivateKey);
      sig.update(signingInput.getBytes(StandardCharsets.US_ASCII));
      String encodedSig = B64_ENC.encodeToString(sig.sign());
      return new SignedQrCredential(activeKeyId, signingInput + "." + encodedSig);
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
      PublicKey verifyKey = verificationKeys.get(kid);
      if (verifyKey == null) {
        return Optional.empty();
      }
      byte[] signatureBytes = B64_DEC.decode(parts[2]);
      Signature verifier = Signature.getInstance("SHA256withECDSAinP1363Format");
      verifier.initVerify(verifyKey);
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

  private static PrivateKey parseEcPrivateKey(String pem) {
    try {
      String stripped =
          pem.replace("\\n", "\n")
              .replace("-----BEGIN PRIVATE KEY-----", "")
              .replace("-----END PRIVATE KEY-----", "")
              .replaceAll("\\s+", "");
      byte[] der = Base64.getDecoder().decode(stripped);
      return KeyFactory.getInstance("EC").generatePrivate(new PKCS8EncodedKeySpec(der));
    } catch (GeneralSecurityException | IllegalArgumentException ex) {
      throw new IllegalStateException("Invalid ES256 private key PEM", ex);
    }
  }

  private static PublicKey parseEcPublicKey(String pem) {
    try {
      String stripped =
          pem.replace("\\n", "\n")
              .replace("-----BEGIN PUBLIC KEY-----", "")
              .replace("-----END PUBLIC KEY-----", "")
              .replaceAll("\\s+", "");
      byte[] der = Base64.getDecoder().decode(stripped);
      return KeyFactory.getInstance("EC").generatePublic(new X509EncodedKeySpec(der));
    } catch (GeneralSecurityException | IllegalArgumentException ex) {
      throw new IllegalStateException("Invalid ES256 public key PEM", ex);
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
