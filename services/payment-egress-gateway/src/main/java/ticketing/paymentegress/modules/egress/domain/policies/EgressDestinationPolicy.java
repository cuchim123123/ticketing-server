package ticketing.paymentegress.modules.egress.domain.policies;

import java.util.Locale;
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
  private final boolean allowInsecureLocalForTests;
  private final int maxTimeoutMs;

  public EgressDestinationPolicy(
      Set<String> allowedHosts, boolean allowInsecureLocalForTests, int maxTimeoutMs) {
    this.allowedHosts =
        allowedHosts.stream()
            .filter(h -> h != null && !h.isBlank())
            .map(h -> h.trim().toLowerCase(Locale.ROOT))
            .collect(Collectors.toUnmodifiableSet());
    this.allowInsecureLocalForTests = allowInsecureLocalForTests;
    this.maxTimeoutMs = maxTimeoutMs;
  }

  public ValidatedEndpoint validateDestination(
      String method, String rawUrl, int requestedTimeoutMs) {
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
    if (trimmed.contains("@") || trimmed.contains("..")) {
      throw new EgressPolicyViolationException("User info or path traversal forbidden in URL");
    }
    Matcher matcher = URL_PATTERN.matcher(trimmed);
    if (!matcher.matches()) {
      throw new EgressPolicyViolationException("Malformed target URL");
    }
    String scheme = matcher.group(1).toLowerCase(Locale.ROOT);
    String authority = matcher.group(2).toLowerCase(Locale.ROOT);
    int colon = authority.indexOf(':');
    String host = colon >= 0 ? authority.substring(0, colon) : authority;
    String path = matcher.group(3) == null ? "/" : matcher.group(3);
    if (host.isBlank()) {
      throw new EgressPolicyViolationException("Target host is required");
    }
    if (host.equals("169.254.169.254")
        || host.startsWith("169.254.")
        || host.endsWith(".internal")) {
      throw new EgressPolicyViolationException("Metadata/link-local egress target forbidden");
    }
    if (!"https".equals(scheme)) {
      if (!(allowInsecureLocalForTests
          && "http".equals(scheme)
          && ("127.0.0.1".equals(host) || "localhost".equals(host)))) {
        throw new EgressPolicyViolationException("Only HTTPS egress is allowed: " + scheme);
      }
    }
    if (!allowedHosts.contains(host)) {
      throw new EgressPolicyViolationException("Egress host not in allowlist: " + host);
    }
    return new ValidatedEndpoint(scheme, host, path, trimmed);
  }
}
