package ticketing.apigateway.modules.routing.domain.policies;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteDecision;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteTarget;

public final class RoutePolicy {
  public static final String INVALID_PATH_SENTINEL = "/__INVALID_PATH__";

  /**
   * Canonicalizes an incoming request path to defeat percent-encoding, double-encoding, backslash,
   * semicolon matrix-parameter, null-byte, and dot-segment path traversal bypasses (ISS-021).
   */
  public static String canonicalizePath(String rawPath) {
    if (rawPath == null || rawPath.isBlank()) {
      return INVALID_PATH_SENTINEL;
    }
    String trimmed = rawPath.trim();
    if (!trimmed.startsWith("/")
        || trimmed.indexOf('\\') >= 0
        || trimmed.indexOf('\0') >= 0
        || trimmed.indexOf(';') >= 0) {
      return INVALID_PATH_SENTINEL;
    }
    String lowerRaw = trimmed.toLowerCase(Locale.ROOT);
    // Reject encoded dot, slash, backslash, null, semicolon, or double-encoding (%25).
    if (lowerRaw.contains("%2e")
        || lowerRaw.contains("%2f")
        || lowerRaw.contains("%5c")
        || lowerRaw.contains("%00")
        || lowerRaw.contains("%3b")
        || lowerRaw.contains("%25")) {
      return INVALID_PATH_SENTINEL;
    }

    String decoded = percentDecodeStrict(trimmed);
    if (decoded == null
        || decoded.indexOf('\\') >= 0
        || decoded.indexOf('\0') >= 0
        || decoded.indexOf(';') >= 0) {
      return INVALID_PATH_SENTINEL;
    }

    // Collapse repeated slashes and reject any "." or ".." path segment.
    List<String> clean = new ArrayList<>();
    for (String seg : decoded.split("/", -1)) {
      if (seg.isEmpty()) {
        continue;
      }
      if (".".equals(seg) || "..".equals(seg) || seg.contains("..")) {
        return INVALID_PATH_SENTINEL;
      }
      clean.add(seg);
    }
    if (clean.isEmpty()) {
      return "/";
    }
    return "/" + String.join("/", clean);
  }

  private static String percentDecodeStrict(String input) {
    int len = input.length();
    StringBuilder out = new StringBuilder(len);
    for (int i = 0; i < len; i++) {
      char c = input.charAt(i);
      if (c != '%') {
        out.append(c);
        continue;
      }
      if (i + 2 >= len) {
        return null;
      }
      int hi = hexDigit(input.charAt(i + 1));
      int lo = hexDigit(input.charAt(i + 2));
      if (hi < 0 || lo < 0) {
        return null;
      }
      int code = (hi << 4) | lo;
      if (code < 0x20 || code == 0x7f) {
        return null;
      }
      out.append((char) code);
      i += 2;
    }
    return out.toString();
  }

  private static int hexDigit(char c) {
    if (c >= '0' && c <= '9') {
      return c - '0';
    }
    if (c >= 'a' && c <= 'f') {
      return 10 + (c - 'a');
    }
    if (c >= 'A' && c <= 'F') {
      return 10 + (c - 'A');
    }
    return -1;
  }

  public RouteDecision resolve(String method, String path) {
    if (path == null || path.isBlank()) {
      return new RouteDecision(RouteTarget.NOT_FOUND, false, false, false, true);
    }
    String normalized = canonicalizePath(path);
    String lowerNorm = normalized.toLowerCase(Locale.ROOT);
    if (INVALID_PATH_SENTINEL.equals(normalized)
        || normalized.contains("..")
        || lowerNorm.startsWith("/api/v1/internal")) {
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
    if (normalized.startsWith("/api/v1/admin/admission")) {
      return new RouteDecision(RouteTarget.ADMISSION, true, false, false, true);
    }
    if (normalized.startsWith("/api/v1/waiting-rooms")
        || normalized.startsWith("/api/v1/admission")) {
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
