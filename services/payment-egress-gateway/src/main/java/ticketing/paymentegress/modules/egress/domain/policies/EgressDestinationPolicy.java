package ticketing.paymentegress.modules.egress.domain.policies;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import ticketing.paymentegress.modules.egress.domain.exceptions.EgressPolicyViolationException;
import ticketing.paymentegress.modules.egress.domain.valueobjects.ValidatedEndpoint;

public final class EgressDestinationPolicy {
  private static final Set<String> ALLOWED_METHODS = Set.of("GET", "POST", "PUT", "DELETE");
  private static final Pattern URL_PATTERN = Pattern.compile("^(https?)://([^/@?#]+)(/.*)?$");

  private final Set<String> allowedHosts;
  private final Map<String, Set<String>> providerAllowedHosts;
  private final boolean allowInsecureLocalForTests;
  private final int maxTimeoutMs;

  public EgressDestinationPolicy(
      Set<String> allowedHosts, boolean allowInsecureLocalForTests, int maxTimeoutMs) {
    this(allowedHosts, Map.of(), allowInsecureLocalForTests, maxTimeoutMs);
  }

  public EgressDestinationPolicy(
      Set<String> allowedHosts,
      Map<String, Set<String>> providerAllowedHosts,
      boolean allowInsecureLocalForTests,
      int maxTimeoutMs) {
    this.allowedHosts = normalizeHosts(allowedHosts);
    Map<String, Set<String>> byProvider = new LinkedHashMap<>();
    if (providerAllowedHosts != null) {
      for (Map.Entry<String, Set<String>> e : providerAllowedHosts.entrySet()) {
        if (e.getKey() != null && !e.getKey().isBlank()) {
          byProvider.put(e.getKey().trim().toLowerCase(Locale.ROOT), normalizeHosts(e.getValue()));
        }
      }
    }
    this.providerAllowedHosts = Map.copyOf(byProvider);
    this.allowInsecureLocalForTests = allowInsecureLocalForTests;
    this.maxTimeoutMs = maxTimeoutMs;
  }

  public ValidatedEndpoint validateDestination(
      String providerCode, String method, String rawUrl, int requestedTimeoutMs) {
    if (providerCode == null || providerCode.isBlank()) {
      throw new EgressPolicyViolationException("providerCode is required");
    }
    String normalizedProvider = providerCode.trim().toLowerCase(Locale.ROOT);
    if (method == null || !ALLOWED_METHODS.contains(method.trim().toUpperCase(Locale.ROOT))) {
      throw new EgressPolicyViolationException("Disallowed HTTP method: " + method);
    }
    if (requestedTimeoutMs <= 0 || requestedTimeoutMs > maxTimeoutMs) {
      throw new EgressPolicyViolationException(
          "Timeout must be between 1 and " + maxTimeoutMs + " ms");
    }
    if (rawUrl == null || rawUrl.isBlank()) {
      throw new EgressPolicyViolationException("Target URL is required");
    }
    String trimmed = rawUrl.trim();
    String lower = trimmed.toLowerCase(Locale.ROOT);
    if (trimmed.contains("@")
        || trimmed.contains("..")
        || trimmed.contains("\\")
        || lower.contains("%2e")
        || lower.contains("%5c")
        || lower.contains("%00")) {
      throw new EgressPolicyViolationException("User info or path traversal forbidden in URL");
    }
    Matcher matcher = URL_PATTERN.matcher(trimmed);
    if (!matcher.matches()) {
      throw new EgressPolicyViolationException("Malformed target URL");
    }
    String scheme = matcher.group(1).toLowerCase(Locale.ROOT);
    String authority = matcher.group(2).toLowerCase(Locale.ROOT);
    if (authority.startsWith("[") || authority.contains("]")) {
      throw new EgressPolicyViolationException("Raw IPv6 literal hosts are forbidden");
    }
    int colon = authority.indexOf(':');
    String host = colon >= 0 ? authority.substring(0, colon) : authority;
    int port = "https".equals(scheme) ? 443 : 80;
    if (colon >= 0) {
      String portText = authority.substring(colon + 1);
      try {
        port = Integer.parseInt(portText);
      } catch (NumberFormatException ex) {
        throw new EgressPolicyViolationException("Invalid target port: " + portText);
      }
      if (port <= 0 || port > 65535) {
        throw new EgressPolicyViolationException("Target port out of range: " + port);
      }
    }
    String path = matcher.group(3) == null ? "/" : matcher.group(3);
    String redactedPath = redactQueryString(path);
    if (host.isBlank()) {
      throw new EgressPolicyViolationException("Target host is required");
    }
    if (host.equals("169.254.169.254")
        || host.startsWith("169.254.")
        || host.endsWith(".internal")
        || host.endsWith(".local")) {
      throw new EgressPolicyViolationException("Metadata/link-local egress target forbidden");
    }
    if ("https".equals(scheme)) {
      if (port != 443 && !allowInsecureLocalForTests) {
        throw new EgressPolicyViolationException("Only standard HTTPS port 443 is allowed");
      }
    } else if (!(allowInsecureLocalForTests
        && "http".equals(scheme)
        && ("127.0.0.1".equals(host) || "localhost".equals(host)))) {
      throw new EgressPolicyViolationException("Only HTTPS egress is allowed: " + scheme);
    }
    if (!allowedHosts.contains(host)) {
      throw new EgressPolicyViolationException("Egress host not in allowlist: " + host);
    }
    if (!providerAllowedHosts.isEmpty()) {
      Set<String> bound = providerAllowedHosts.get(normalizedProvider);
      if (bound == null || !bound.contains(host)) {
        throw new EgressPolicyViolationException(
            "Host " + host + " is not bound to provider " + normalizedProvider);
      }
    }
    return new ValidatedEndpoint(scheme, host, port, path, redactedPath, trimmed);
  }

  public static String redactQueryString(String path) {
    if (path == null || path.isBlank()) {
      return "/";
    }
    int q = path.indexOf('?');
    return q >= 0 ? path.substring(0, q) + "?[REDACTED]" : path;
  }

  private static Set<String> normalizeHosts(Set<String> hosts) {
    if (hosts == null) {
      return Set.of();
    }
    return hosts.stream()
        .filter(h -> h != null && !h.isBlank())
        .map(h -> h.trim().toLowerCase(Locale.ROOT))
        .collect(Collectors.toUnmodifiableSet());
  }
}
