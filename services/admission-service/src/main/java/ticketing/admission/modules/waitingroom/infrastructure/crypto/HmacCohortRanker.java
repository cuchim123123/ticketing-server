package ticketing.admission.modules.waitingroom.infrastructure.crypto;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import ticketing.admission.modules.waitingroom.application.ports.outbound.CohortRankerPort;

/**
 * ADR-03 CSPRNG seed + HMAC-SHA256 deterministic cohort ranker. Reuses a single initialized {@link
 * Mac} per batch so 100,000 entrants are scored in O(N) before a single O(N log N) sort.
 */
public final class HmacCohortRanker implements CohortRankerPort {
  private final SecureRandom secureRandom = new SecureRandom();

  @Override
  public String generateCsprngSeedHex() {
    byte[] seed = new byte[32];
    secureRandom.nextBytes(seed);
    return HexFormat.of().formatHex(seed);
  }

  @Override
  public long deterministicRankScore(String seedHex, UUID campaignId, UUID entryId) {
    try {
      byte[] keyBytes = HexFormat.of().parseHex(seedHex);
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(keyBytes, "HmacSHA256"));
      String msg = campaignId + ":" + entryId;
      byte[] digest = mac.doFinal(msg.getBytes(StandardCharsets.UTF_8));
      return ByteBuffer.wrap(digest, 0, 8).getLong() & Long.MAX_VALUE;
    } catch (GeneralSecurityException ex) {
      throw new IllegalStateException("HMAC-SHA256 ranking failed", ex);
    }
  }

  @Override
  public Map<UUID, Long> scoreBatch(String seedHex, UUID campaignId, List<UUID> entryIds) {
    try {
      byte[] keyBytes = HexFormat.of().parseHex(seedHex);
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(keyBytes, "HmacSHA256"));
      String prefix = campaignId + ":";
      Map<UUID, Long> scores = new HashMap<>(Math.max(16, (entryIds.size() * 4) / 3 + 1));
      for (UUID entryId : entryIds) {
        byte[] digest = mac.doFinal((prefix + entryId).getBytes(StandardCharsets.UTF_8));
        long score = ByteBuffer.wrap(digest, 0, 8).getLong() & Long.MAX_VALUE;
        scores.put(entryId, score);
      }
      return scores;
    } catch (GeneralSecurityException ex) {
      throw new IllegalStateException("HMAC-SHA256 batch ranking failed", ex);
    }
  }
}
