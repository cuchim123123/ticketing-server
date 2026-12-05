package ticketing.apigateway.modules.routing.infrastructure.ratelimit;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import ticketing.apigateway.modules.routing.application.ports.outbound.RateLimiterPort;

/** Lock-free concurrent per-key edge rate limiter with bounded cardinality eviction. */
public final class ConcurrentEdgeRateLimiter implements RateLimiterPort {
  private static final int MAX_TRACKED_KEYS = 16_384;

  private final int permitsPerMinute;
  private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>(512);
  private final AtomicLong lastSweepMinute = new AtomicLong(0L);

  public ConcurrentEdgeRateLimiter(int permitsPerMinute) {
    if (permitsPerMinute <= 0) {
      throw new IllegalArgumentException("permitsPerMinute must be positive");
    }
    this.permitsPerMinute = permitsPerMinute;
  }

  @Override
  public boolean tryAcquire(String key, Instant now) {
    long minuteBucket = now.getEpochSecond() / 60L;
    if (buckets.size() > MAX_TRACKED_KEYS) {
      evictExpired(minuteBucket);
    }
    Bucket bucket = buckets.computeIfAbsent(key, k -> new Bucket(minuteBucket));
    return bucket.tryAcquire(minuteBucket, permitsPerMinute);
  }

  private void evictExpired(long currentMinute) {
    long prev = lastSweepMinute.get();
    if (prev == currentMinute || !lastSweepMinute.compareAndSet(prev, currentMinute)) {
      return;
    }
    for (Map.Entry<String, Bucket> entry : buckets.entrySet()) {
      if (entry.getValue().minute.get() < currentMinute) {
        buckets.remove(entry.getKey(), entry.getValue());
      }
    }
    if (buckets.size() > MAX_TRACKED_KEYS) {
      buckets.clear();
    }
  }

  private static final class Bucket {
    private final AtomicLong minute;
    private final AtomicInteger count = new AtomicInteger(0);

    private Bucket(long initialMinute) {
      this.minute = new AtomicLong(initialMinute);
    }

    private boolean tryAcquire(long currentMinute, int limit) {
      long seen = minute.get();
      if (seen != currentMinute && minute.compareAndSet(seen, currentMinute)) {
        count.set(0);
      }
      int next = count.incrementAndGet();
      return next <= limit;
    }
  }
}
