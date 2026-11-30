package ticketing.identity.modules.account.application.queries.getjwks;

import java.util.Objects;
import ticketing.identity.modules.account.application.ports.outbound.JwksProvider;

public final class GetJwksHandler {
  private final JwksProvider jwksProvider;

  public GetJwksHandler(JwksProvider jwksProvider) {
    this.jwksProvider = Objects.requireNonNull(jwksProvider, "jwksProvider required");
  }

  public GetJwksResult handle(GetJwksQuery query) {
    Objects.requireNonNull(query, "query required");
    return new GetJwksResult(jwksProvider.publicKeys());
  }
}
