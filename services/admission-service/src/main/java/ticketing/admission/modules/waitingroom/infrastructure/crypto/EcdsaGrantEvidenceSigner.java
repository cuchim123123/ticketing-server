package ticketing.admission.modules.waitingroom.infrastructure.crypto;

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
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.application.ports.outbound.GrantEvidenceSignerPort;

/**
 * Persistent, rotatable multi-{@code kid} ES256 (ECDSA P-256) grant binding evidence signer. Fails
 * fast in non-test environments if no external private key PEM is configured, preventing ephemeral
 * restart key invalidation across pods (ISS-010).
 */
public final class EcdsaGrantEvidenceSigner implements GrantEvidenceSignerPort {
  private static final Base64.Encoder URL_ENCODER = Base64.getUrlEncoder().withoutPadding();
  private static final Base64.Decoder URL_DECODER = Base64.getUrlDecoder();
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  private final String activeKid;
  private final PrivateKey signingPrivateKey;
  private final PublicKey activePublicKey;
  private final Map<String, PublicKey> verificationKeys;

  /** Test-only ephemeral constructor. */
  public EcdsaGrantEvidenceSigner() {
    this("admission-es256-test", null, null, Map.of(), true);
  }

  public EcdsaGrantEvidenceSigner(
      String activeKid,
      String privateKeyPem,
      String publicKeyPem,
      Map<String, String> additionalVerificationPublicKeysPem,
      boolean allowEphemeralFallback) {
    this.activeKid =
        (activeKid == null || activeKid.isBlank()) ? "admission-es256-v1" : activeKid.trim();
    Map<String, PublicKey> keyRing = new LinkedHashMap<>();
    if (privateKeyPem != null && !privateKeyPem.isBlank()) {
      this.signingPrivateKey = parseEcPrivateKey(privateKeyPem);
      this.activePublicKey =
          (publicKeyPem != null && !publicKeyPem.isBlank()) ? parseEcPublicKey(publicKeyPem) : null;
      if (this.activePublicKey != null) {
        keyRing.put(this.activeKid, this.activePublicKey);
      }
    } else if (allowEphemeralFallback) {
      KeyPair generated = generateEphemeralKeyPair();
      this.signingPrivateKey = generated.getPrivate();
      this.activePublicKey = generated.getPublic();
      keyRing.put(this.activeKid, this.activePublicKey);
    } else {
      throw new IllegalStateException(
          "Persistent ES256 signing private key (ticketing.admission.signing-private-key-pem) is"
              + " required outside test profile");
    }
    if (additionalVerificationPublicKeysPem != null) {
      for (Map.Entry<String, String> entry : additionalVerificationPublicKeysPem.entrySet()) {
        if (entry.getKey() != null
            && !entry.getKey().isBlank()
            && entry.getValue() != null
            && !entry.getValue().isBlank()) {
          keyRing.put(entry.getKey().trim(), parseEcPublicKey(entry.getValue()));
        }
      }
    }
    this.verificationKeys = Collections.unmodifiableMap(keyRing);
  }

  @Override
  public String signBindingEvidence(
      UUID grantId,
      UUID campaignId,
      UUID customerId,
      UUID performanceId,
      int laneId,
      long bindingGeneration,
      Instant expiresAt) {
    String headerJson =
        "{\"alg\":\"ES256\",\"typ\":\"ADMISSION_BINDING\",\"kid\":\"" + activeKid + "\"}";
    String header = URL_ENCODER.encodeToString(headerJson.getBytes(StandardCharsets.UTF_8));
    String payloadJson =
        "{\"gid\":\""
            + grantId
            + "\",\"cid\":\""
            + campaignId
            + "\",\"sub\":\""
            + customerId
            + "\",\"pid\":\""
            + performanceId
            + "\",\"lane\":"
            + laneId
            + ",\"gen\":"
            + bindingGeneration
            + ",\"exp\":"
            + expiresAt.getEpochSecond()
            + "}";
    String payload = URL_ENCODER.encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));
    String signingInput = header + "." + payload;
    try {
      Signature signer = Signature.getInstance("SHA256withECDSAinP1363Format");
      signer.initSign(signingPrivateKey);
      signer.update(signingInput.getBytes(StandardCharsets.UTF_8));
      return signingInput + "." + URL_ENCODER.encodeToString(signer.sign());
    } catch (GeneralSecurityException ex) {
      throw new IllegalStateException("Failed signing grant binding evidence", ex);
    }
  }

  public Optional<JsonNode> verifyBindingEvidence(String jws, Instant now) {
    if (jws == null || jws.isBlank()) {
      return Optional.empty();
    }
    String[] parts = jws.split("\\.");
    if (parts.length != 3) {
      return Optional.empty();
    }
    try {
      JsonNode header = OBJECT_MAPPER.readTree(URL_DECODER.decode(parts[0]));
      if (!"ES256".equals(header.path("alg").asText(""))) {
        return Optional.empty();
      }
      String kid = header.path("kid").asText(activeKid);
      PublicKey pub = verificationKeys.get(kid);
      if (pub == null) {
        return Optional.empty();
      }
      Signature verifier = Signature.getInstance("SHA256withECDSAinP1363Format");
      verifier.initVerify(pub);
      verifier.update((parts[0] + "." + parts[1]).getBytes(StandardCharsets.UTF_8));
      if (!verifier.verify(URL_DECODER.decode(parts[2]))) {
        return Optional.empty();
      }
      JsonNode payload = OBJECT_MAPPER.readTree(URL_DECODER.decode(parts[1]));
      long exp = payload.path("exp").asLong(0L);
      if (exp <= now.getEpochSecond()) {
        return Optional.empty();
      }
      return Optional.of(payload);
    } catch (GeneralSecurityException | IOException | IllegalArgumentException ex) {
      return Optional.empty();
    }
  }

  public String activeKid() {
    return activeKid;
  }

  public Optional<String> activePublicKeyPem() {
    if (activePublicKey == null) {
      return Optional.empty();
    }
    return Optional.of(
        "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(activePublicKey.getEncoded())
            + "\n-----END PUBLIC KEY-----");
  }

  private static KeyPair generateEphemeralKeyPair() {
    try {
      KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
      gen.initialize(256);
      return gen.generateKeyPair();
    } catch (GeneralSecurityException ex) {
      throw new IllegalStateException("Failed to initialize ECDSA grant signer", ex);
    }
  }

  private static PrivateKey parseEcPrivateKey(String pem) {
    try {
      String clean =
          pem.replace("-----BEGIN PRIVATE KEY-----", "")
              .replace("-----END PRIVATE KEY-----", "")
              .replaceAll("\\s+", "");
      byte[] der = Base64.getDecoder().decode(clean);
      return KeyFactory.getInstance("EC").generatePrivate(new PKCS8EncodedKeySpec(der));
    } catch (GeneralSecurityException | IllegalArgumentException ex) {
      throw new IllegalStateException("Invalid ES256 private key PEM", ex);
    }
  }

  private static PublicKey parseEcPublicKey(String pem) {
    try {
      String clean =
          pem.replace("-----BEGIN PUBLIC KEY-----", "")
              .replace("-----END PUBLIC KEY-----", "")
              .replaceAll("\\s+", "");
      byte[] der = Base64.getDecoder().decode(clean);
      return KeyFactory.getInstance("EC").generatePublic(new X509EncodedKeySpec(der));
    } catch (GeneralSecurityException | IllegalArgumentException ex) {
      throw new IllegalStateException("Invalid ES256 public key PEM", ex);
    }
  }
}
