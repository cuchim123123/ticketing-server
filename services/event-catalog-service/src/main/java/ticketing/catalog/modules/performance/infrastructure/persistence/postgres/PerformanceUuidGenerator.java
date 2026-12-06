package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.security.SecureRandom;
import java.util.UUID;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceIdGenerator;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;

public final class PerformanceUuidGenerator implements PerformanceIdGenerator {
  private static final SecureRandom RANDOM = new SecureRandom();
  private static final Object LOCK = new Object();
  private static long lastTimestampMs = -1L;
  private static int sequence = 0;

  /**
   * Generates a strictly monotonic RFC 9562 UUIDv7 (48-bit Unix epoch milliseconds, 12-bit
   * monotonic counter with millisecond rollover, and 62-bit cryptographic randomness).
   */
  public static UUID nextUuidV7() {
    long ts;
    int seq;
    synchronized (LOCK) {
      ts = System.currentTimeMillis();
      if (ts > lastTimestampMs) {
        lastTimestampMs = ts;
        sequence = RANDOM.nextInt(1024);
      } else {
        sequence++;
        if (sequence > 0xFFF) {
          lastTimestampMs++;
          sequence = 0;
        }
        ts = lastTimestampMs;
      }
      seq = sequence;
    }
    long msb = ((ts & 0xFFFF_FFFF_FFFFL) << 16) | 0x7000L | (seq & 0x0FFFL);
    long lsb = (RANDOM.nextLong() & 0x3FFF_FFFF_FFFF_FFFFL) | 0x8000_0000_0000_0000L;
    return new UUID(msb, lsb);
  }

  @Override
  public PerformanceId nextPerformanceId() {
    return new PerformanceId(nextUuidV7());
  }

  @Override
  public CategoryId nextCategoryId() {
    return new CategoryId(nextUuidV7());
  }

  @Override
  public UUID nextMessageId() {
    return nextUuidV7();
  }
}
