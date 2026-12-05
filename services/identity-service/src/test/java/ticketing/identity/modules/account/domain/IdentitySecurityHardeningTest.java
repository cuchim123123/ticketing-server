package ticketing.identity.modules.account.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.DisplayName;
import ticketing.identity.modules.account.domain.valueobjects.Email;
import ticketing.identity.modules.account.domain.valueobjects.UserId;
import ticketing.identity.modules.account.infrastructure.security.RsaJwtAccessTokenService;

final class IdentitySecurityHardeningTest {

  @Test
  void failsFastWhenSigningKeyMissingOutsideTestAndSupportsKeyRotationRing() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    assertThrows(
        IllegalStateException.class,
        () ->
            new RsaJwtAccessTokenService(
                "ticketing-identity-service",
                "ticketing-api",
                "k-prod",
                "",
                Map.of(),
                false,
                Duration.ofMinutes(15),
                Duration.ofSeconds(15),
                mapper));

    KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
    gen.initialize(2048);
    KeyPair kpOld = gen.generateKeyPair();
    KeyPair kpNew = gen.generateKeyPair();

    String oldPrivPem =
        "-----BEGIN PRIVATE KEY-----\n"
            + Base64.getEncoder().encodeToString(kpOld.getPrivate().getEncoded())
            + "\n-----END PRIVATE KEY-----";
    String oldPubPem =
        "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(kpOld.getPublic().getEncoded())
            + "\n-----END PUBLIC KEY-----";
    String newPrivPem =
        "-----BEGIN PRIVATE KEY-----\n"
            + Base64.getEncoder().encodeToString(kpNew.getPrivate().getEncoded())
            + "\n-----END PRIVATE KEY-----";

    Instant now = Instant.parse("2026-12-06T03:00:00Z");
    User user =
        User.register(
            new UserId(UUID.randomUUID()),
            new Email("rotate@ticketing.io"),
            new DisplayName("Rotate User"),
            now);

    RsaJwtAccessTokenService oldSigner =
        new RsaJwtAccessTokenService(
            "ticketing-identity-service",
            "ticketing-api",
            "k1",
            oldPrivPem,
            Map.of(),
            false,
            Duration.ofMinutes(15),
            Duration.ofSeconds(15),
            mapper);
    String oldToken = oldSigner.issue(user, Set.of(UUID.randomUUID()), now).token();

    RsaJwtAccessTokenService rotatedSigner =
        new RsaJwtAccessTokenService(
            "ticketing-identity-service",
            "ticketing-api",
            "k2",
            newPrivPem,
            Map.of("k1", oldPubPem),
            false,
            Duration.ofMinutes(15),
            Duration.ofSeconds(15),
            mapper);

    assertEquals(2, rotatedSigner.publicKeys().size());
    assertTrue(
        rotatedSigner.verify(oldToken, now).isPresent(),
        "Token signed by previous kid k1 must remain valid during rotation window");
    String newToken = rotatedSigner.issue(user, Set.of(), now).token();
    assertTrue(rotatedSigner.verify(newToken, now).isPresent());
  }
}
