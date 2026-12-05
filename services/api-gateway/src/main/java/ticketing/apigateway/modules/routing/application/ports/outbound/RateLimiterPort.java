package ticketing.apigateway.modules.routing.application.ports.outbound;

import java.time.Instant;

public interface RateLimiterPort {
  boolean tryAcquire(String key, Instant now);
}
