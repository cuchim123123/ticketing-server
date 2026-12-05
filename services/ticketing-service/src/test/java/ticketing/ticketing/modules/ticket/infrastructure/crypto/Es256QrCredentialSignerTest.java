package ticketing.ticketing.modules.ticket.infrastructure.crypto;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.ECGenParameterSpec;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ticketing.ticketing.modules.ticket.application.models.SignedQrCredential;
import ticketing.ticketing.modules.ticket.application.models.VerifiedQrCredential;

final class Es256QrCredentialSignerTest {
  @Test
  void failsFastWithoutPersistentKeysOutsideTestAndSurvivesRestartAndRotation() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    // ISS-010: Fail fast outside test profile when persistent PEM keys are absent
    assertThrows(
        IllegalStateException.class,
        () -> new Es256QrCredentialSigner("kid-prod", "", "", Map.of(), false, mapper));

    KeyPair kp1 = generateP256();
    KeyPair kp2 = generateP256();
    String priv1 = toPem("PRIVATE KEY", kp1.getPrivate().getEncoded());
    String pub1 = toPem("PUBLIC KEY", kp1.getPublic().getEncoded());
    String priv2 = toPem("PRIVATE KEY", kp2.getPrivate().getEncoded());
    String pub2 = toPem("PUBLIC KEY", kp2.getPublic().getEncoded());

    // Instance 1 signs with kid-v1
    Es256QrCredentialSigner node1 =
        new Es256QrCredentialSigner("kid-v1", priv1, pub1, Map.of(), false, mapper);
    UUID ticketId = UUID.randomUUID();
    UUID bookingId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    SignedQrCredential credV1 = node1.signCredential(ticketId, bookingId, perfId, catId, 1);
    assertEquals("kid-v1", credV1.keyId());

    // Restarted Instance 2 with same persistent key verifies credV1 cleanly
    Es256QrCredentialSigner restarted =
        new Es256QrCredentialSigner("kid-v1", priv1, pub1, Map.of(), false, mapper);
    Optional<VerifiedQrCredential> verifiedAfterRestart =
        restarted.verifyCredential(credV1.compactJws());
    assertTrue(verifiedAfterRestart.isPresent());
    assertEquals(ticketId, verifiedAfterRestart.get().ticketId());

    // Rotated Instance 3 signs with kid-v2 while keeping kid-v1 in verification key ring
    Es256QrCredentialSigner rotated =
        new Es256QrCredentialSigner("kid-v2", priv2, pub2, Map.of("kid-v1", pub1), false, mapper);
    SignedQrCredential credV2 = rotated.signCredential(ticketId, bookingId, perfId, catId, 2);
    assertEquals("kid-v2", credV2.keyId());

    assertTrue(rotated.verifyCredential(credV1.compactJws()).isPresent());
    assertTrue(rotated.verifyCredential(credV2.compactJws()).isPresent());
  }

  private static KeyPair generateP256() throws Exception {
    KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
    gen.initialize(new ECGenParameterSpec("secp256r1"));
    return gen.generateKeyPair();
  }

  private static String toPem(String type, byte[] der) {
    return "-----BEGIN "
        + type
        + "-----\n"
        + Base64.getEncoder().encodeToString(der)
        + "\n-----END "
        + type
        + "-----";
  }
}
