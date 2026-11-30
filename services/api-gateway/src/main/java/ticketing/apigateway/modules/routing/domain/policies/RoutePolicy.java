package ticketing.apigateway.modules.routing.domain.policies;

import ticketing.apigateway.modules.routing.domain.valueobjects.RouteDecision;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteTarget;

public final class RoutePolicy {
  public RouteDecision resolve(String method, String path) {
    if (path == null || path.isBlank()) {
      return new RouteDecision(RouteTarget.NOT_FOUND, false, false, false, true);
    }
    String normalized = path.trim();
    if (normalized.contains("..") || normalized.startsWith("/api/v1/internal")) {
      return new RouteDecision(RouteTarget.BLOCKED_INTERNAL, false, false, false, true);
    }
    if (normalized.equals("/.well-known/jwks.json")) {
      return new RouteDecision(RouteTarget.IDENTITY, false, false, false, false);
    }
    if (normalized.startsWith("/api/v1/webhooks/payments/")) {
      return new RouteDecision(RouteTarget.PAYMENT, false, true, false, true);
    }
    if (normalized.startsWith("/api/v1/auth/")) {
      return new RouteDecision(RouteTarget.IDENTITY, false, false, false, true);
    }
    if (normalized.startsWith("/api/v1/users/")
        || normalized.startsWith("/api/v1/admin/users")
        || normalized.startsWith("/api/v1/admin/customer-groups")) {
      return new RouteDecision(RouteTarget.IDENTITY, true, false, false, true);
    }
    if (normalized.startsWith("/api/v1/public/")) {
      return new RouteDecision(RouteTarget.PROJECTION, false, false, false, false);
    }
    if (normalized.startsWith("/api/v1/admin/events/") && normalized.contains("/campaigns")) {
      return new RouteDecision(RouteTarget.CAMPAIGN, true, false, false, true);
    }
    if (normalized.startsWith("/api/v1/events/") && normalized.endsWith("/campaigns")) {
      return new RouteDecision(RouteTarget.CAMPAIGN, false, false, false, true);
    }
    if (normalized.startsWith("/api/v1/campaigns/") && normalized.contains("/queue")) {
      return new RouteDecision(RouteTarget.ADMISSION, true, false, false, true);
    }
    if (normalized.startsWith("/api/v1/campaigns")
        || normalized.startsWith("/api/v1/admin/campaigns")
        || normalized.startsWith("/api/v1/admin/campaign-offers")
        || normalized.startsWith("/api/v1/admin/offers")) {
      boolean admin = normalized.startsWith("/api/v1/admin/");
      return new RouteDecision(RouteTarget.CAMPAIGN, admin, false, false, true);
    }
    if (normalized.startsWith("/api/v1/venues")
        || normalized.startsWith("/api/v1/admin/venues")
        || normalized.startsWith("/api/v1/events")
        || normalized.startsWith("/api/v1/admin/events")
        || normalized.startsWith("/api/v1/performances")
        || normalized.startsWith("/api/v1/admin/performances")
        || normalized.startsWith("/api/v1/admin/ticket-categories")
        || normalized.startsWith("/api/v1/admin/categories")) {
      boolean admin = normalized.startsWith("/api/v1/admin/");
      return new RouteDecision(RouteTarget.CATALOG, admin, false, false, admin);
    }
    if (normalized.startsWith("/api/v1/waiting-rooms")
        || normalized.startsWith("/api/v1/admission")
        || normalized.startsWith("/api/v1/admin/admission")) {
      boolean publicSnapshot = "GET".equalsIgnoreCase(method) && normalized.endsWith("/snapshot");
      return new RouteDecision(
          RouteTarget.ADMISSION, !publicSnapshot, false, false, !publicSnapshot);
    }
    if (normalized.startsWith("/api/v1/reservations")
        || normalized.startsWith("/api/v1/admin/inventory")) {
      return new RouteDecision(RouteTarget.INVENTORY, true, false, false, true);
    }
    if ((normalized.startsWith("/api/v1/bookings/") && normalized.endsWith("/stream"))
        || normalized.startsWith("/sse/v1/bookings/")) {
      return new RouteDecision(RouteTarget.PROJECTION, true, false, true, true);
    }
    if ((normalized.startsWith("/api/v1/bookings/") && normalized.endsWith("/payment-attempts"))
        || normalized.startsWith("/api/v1/payment-sessions")) {
      return new RouteDecision(RouteTarget.PAYMENT, true, false, false, true);
    }
    if (normalized.startsWith("/api/v1/bookings")
        || normalized.startsWith("/api/v1/admin/bookings")) {
      return new RouteDecision(RouteTarget.BOOKING, true, false, false, true);
    }
    if (normalized.startsWith("/api/v1/payment-providers")) {
      return new RouteDecision(RouteTarget.PAYMENT, false, false, false, false);
    }
    if (normalized.startsWith("/api/v1/payments")
        || normalized.startsWith("/api/v1/admin/payment-resolutions")) {
      return new RouteDecision(RouteTarget.PAYMENT, true, false, false, true);
    }
    if (normalized.startsWith("/api/v1/tickets")
        || normalized.startsWith("/api/v1/gate/")
        || normalized.startsWith("/api/v1/admin/tickets")) {
      return new RouteDecision(RouteTarget.TICKETING, true, false, false, true);
    }
    return new RouteDecision(RouteTarget.NOT_FOUND, false, false, false, true);
  }
}
