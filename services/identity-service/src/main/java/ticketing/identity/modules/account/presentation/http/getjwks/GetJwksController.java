package ticketing.identity.modules.account.presentation.http.getjwks;

import java.util.Objects;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.account.application.queries.getjwks.GetJwksHandler;
import ticketing.identity.modules.account.application.queries.getjwks.GetJwksQuery;

@RestController
public final class GetJwksController {
  private final GetJwksHandler handler;

  public GetJwksController(GetJwksHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/.well-known/jwks.json")
  public GetJwksResponse getJwks() {
    var keys =
        handler.handle(new GetJwksQuery()).keys().stream()
            .map(
                k -> new GetJwksResponse.KeyEntry(k.kty(), k.use(), k.alg(), k.kid(), k.n(), k.e()))
            .toList();
    return new GetJwksResponse(keys);
  }
}
