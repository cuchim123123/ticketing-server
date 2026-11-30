package ticketing.admission.modules.waitingroom.infrastructure.crypto;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.application.ports.outbound.GrantEvidenceSignerPort;

public final class EcdsaGrantEvidenceSigner implements GrantEvidenceSignerPort {
  private static final Base64.Encoder URL_ENCODER = Base64.getUrlEncoder().withoutPadding();
  private final KeyPair keyPair;

  public EcdsaGrantEvidenceSigner() {
    try {
      KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
      gen.initialize(256);
      this.keyPair = gen.generateKeyPair();
    } catch (GeneralSecurityException ex) {
      throw new IllegalStateException("Failed to initialize ECDSA grant signer", ex);
    }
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
    String header =
        URL_ENCODER.encodeToString(
            "{\"alg\":\"ES256\",\"typ\":\"ADMISSION_BINDING\"}".getBytes(StandardCharsets.UTF_8));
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
      signer.initSign(keyPair.getPrivate());
      signer.update(signingInput.getBytes(StandardCharsets.UTF_8));
      return signingInput + "." + URL_ENCODER.encodeToString(signer.sign());
    } catch (GeneralSecurityException ex) {
      throw new IllegalStateException("Failed signing grant binding evidence", ex);
    }
  }
}
