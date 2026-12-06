package ticketing.inventoryreservation.modules.inventory.infrastructure.crypto;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;
import org.junit.jupiter.api.Test;

final class UuidInventoryIdGeneratorTest {

  @Test
  void generatesStrictlyMonotonicRfc9562UuidV7AcrossCounterRollover() {
    UuidInventoryIdGenerator gen = new UuidInventoryIdGenerator();
    long beforeMs = System.currentTimeMillis();
    UUID prev = null;
    for (int i = 0; i < 5_000; i++) {
      UUID cur = gen.nextId();
      assertEquals(7, cur.version(), "Expected RFC 9562 version 7");
      assertEquals(2, cur.variant(), "Expected RFC 4122/9562 variant 2");
      long embeddedMs = cur.getMostSignificantBits() >>> 16;
      assertTrue(embeddedMs >= beforeMs, "Embedded timestamp must not predate generation start");
      if (prev != null) {
        assertTrue(
            prev.toString().compareTo(cur.toString()) < 0,
            "UUIDv7 must be strictly monotonic even across 12-bit sub-ms rollover at i=" + i);
      }
      prev = cur;
    }
  }
}
