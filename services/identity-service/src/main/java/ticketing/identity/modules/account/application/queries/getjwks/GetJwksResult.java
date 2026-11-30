package ticketing.identity.modules.account.application.queries.getjwks;

import java.util.List;
import ticketing.identity.modules.account.application.models.JwkKey;

public record GetJwksResult(List<JwkKey> keys) {
  public GetJwksResult {
    keys = List.copyOf(keys);
  }
}
