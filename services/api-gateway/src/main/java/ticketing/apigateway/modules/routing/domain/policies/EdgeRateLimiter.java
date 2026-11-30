package ticketing.apigateway.modules.routing.domain.policies;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

public final class EdgeRateLimiter {
  private static final int MAX_TRACKED_KEYS = 8192;

  private final int permitsPerMinute;
  private final Map<String, WindowCounter> counters;

  public EdgeRateLimiter(int permitsPerMinute) {
    if (permitsPerMinute <= 0) {
      throw new IllegalArgumentException("permitsPerMinute must be positive");
    }
    this.permitsPerMinute = permitsPerMinute;
    this.counters = new BoundedCounterMap(MAX_TRACKED_KEYS);
  }

  public synchronized boolean tryAcquire(String key, Instant now) {
    long minuteBucket = now.getEpochSecond() / 60L;
    WindowCounter current = counters.get(key);
    if (current == null || current.minuteBucket != minuteBucket) {
      counters.put(key, new WindowCounter(minuteBucket, 1));
      return true;
    }
    if (current.count >= permitsPerMinute) {
      return false;
    }
    counters.put(key, new WindowCounter(minuteBucket, current.count + 1));
    return true;
  }

  private record WindowCounter(long minuteBucket, int count) {}

  private static final class BoundedCounterMap extends LinkedHashMap<String, WindowCounter> {
    private static final long serialVersionUID = 1L;
    private final int maxEntries;

    private BoundedCounterMap(int maxEntries) {
      super(256, 0.75f, true);
      this.maxEntries = maxEntries;
    }

    @Override
    protected boolean removeEldestEntry(Map.Entry<String, WindowCounter> eldest) {
      return size() > maxEntries;
    }
  }
}
