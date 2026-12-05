package ticketing.paymentegress.modules.egress.domain.valueobjects;

import java.util.Objects;

public record ValidatedEndpoint(
    String scheme, String host, int port, String path, String redactedPath, String fullUrl) {
  public ValidatedEndpoint {
    Objects.requireNonNull(scheme, "scheme required");
    Objects.requireNonNull(host, "host required");
    Objects.requireNonNull(path, "path required");
    Objects.requireNonNull(redactedPath, "redactedPath required");
    Objects.requireNonNull(fullUrl, "fullUrl required");
  }
}
