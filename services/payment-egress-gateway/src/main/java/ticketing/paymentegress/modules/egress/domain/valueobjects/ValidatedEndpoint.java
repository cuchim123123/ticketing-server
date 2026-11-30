package ticketing.paymentegress.modules.egress.domain.valueobjects;

import java.util.Objects;

public record ValidatedEndpoint(String scheme, String host, String path, String fullUrl) {
  public ValidatedEndpoint {
    Objects.requireNonNull(scheme, "scheme required");
    Objects.requireNonNull(host, "host required");
    Objects.requireNonNull(path, "path required");
    Objects.requireNonNull(fullUrl, "fullUrl required");
  }
}
