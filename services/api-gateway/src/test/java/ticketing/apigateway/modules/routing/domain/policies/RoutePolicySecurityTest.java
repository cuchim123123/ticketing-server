package ticketing.apigateway.modules.routing.domain.policies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteDecision;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteTarget;

final class RoutePolicySecurityTest {
  private final RoutePolicy policy = new RoutePolicy();

  @Test
  void blocksAllEncodedTraversalAndInternalPathBypassVariants() {
    String[] blocked = {
      "/api/v1/internal/leases",
      "/api/v1/%69nternal/leases",
      "/api/v1/%49NTERNAL/leases",
      "//api/v1/internal/leases",
      "/api/v1/events/..%2finternal/leases",
      "/api/v1/events/%2e%2e/internal/leases",
      "/api/v1/events/%252e%252e/internal/leases",
      "/api/v1/events/..\\internal/leases",
      "/api/v1/events;bypass/internal",
      "/sse/v1/bookings/%2e%2e/internal"
    };
    for (String path : blocked) {
      RouteDecision d = policy.resolve("GET", path);
      assertEquals(RouteTarget.BLOCKED_INTERNAL, d.target(), "Must block: " + path);
    }
  }

  @Test
  void adminAdmissionSnapshotAlwaysRequiresAuthentication() {
    RouteDecision adminSnap = policy.resolve("GET", "/api/v1/admin/admission/room-1/snapshot");
    assertEquals(RouteTarget.ADMISSION, adminSnap.target());
    assertTrue(adminSnap.authRequired(), "Admin admission snapshot MUST require auth");

    RouteDecision publicSnap = policy.resolve("GET", "/api/v1/waiting-rooms/room-1/snapshot");
    assertEquals(RouteTarget.ADMISSION, publicSnap.target());
    assertEquals(false, publicSnap.authRequired());
  }
}
