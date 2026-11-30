package ticketing.apigateway.modules.routing.domain.valueobjects;

import java.util.Objects;

public record RouteDecision(
    RouteTarget target,
    boolean authRequired,
    boolean webhookRawPassthrough,
    boolean sseStream,
    boolean noStoreResponse) {
  public RouteDecision {
    Objects.requireNonNull(target, "target required");
  }
}
