package ticketing.inventoryreservation.modules.inventory.infrastructure.crypto;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;

public final class Sha256HashAdapter implements HashPort {
  private static final ThreadLocal<MessageDigest> SHA256 =
      ThreadLocal.withInitial(() -> newDigest("SHA-256"));
  private static final ThreadLocal<MessageDigest> SHA1 =
      ThreadLocal.withInitial(() -> newDigest("SHA-1"));

  @Override
  public String sha256Hex(String input) {
    return digestHex(SHA256.get(), input);
  }

  @Override
  public String chainHashHex(String input) {
    return digestHex(SHA1.get(), input);
  }

  private static String digestHex(MessageDigest md, String input) {
    md.reset();
    byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
    StringBuilder sb = new StringBuilder(digest.length * 2);
    for (byte b : digest) {
      sb.append(Character.forDigit((b >>> 4) & 0x0f, 16));
      sb.append(Character.forDigit(b & 0x0f, 16));
    }
    return sb.toString();
  }

  private static MessageDigest newDigest(String algorithm) {
    try {
      return MessageDigest.getInstance(algorithm);
    } catch (NoSuchAlgorithmException ex) {
      throw new IllegalStateException(algorithm + " unavailable", ex);
    }
  }
}
