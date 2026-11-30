package ticketing.identity.modules.account.presentation.http.getjwks;

import java.util.List;

public record GetJwksResponse(List<KeyEntry> keys) {
  public GetJwksResponse {
    keys = List.copyOf(keys);
  }

  public record KeyEntry(String kty, String use, String alg, String kid, String n, String e) {}
}
