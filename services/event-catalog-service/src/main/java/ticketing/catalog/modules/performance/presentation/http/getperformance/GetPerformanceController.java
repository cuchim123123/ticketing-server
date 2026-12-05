package ticketing.catalog.modules.performance.presentation.http.getperformance;

import java.util.Objects;
import java.util.UUID;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.performance.application.queries.getperformance.GetPerformanceHandler;
import ticketing.catalog.modules.performance.application.queries.getperformance.GetPerformanceQuery;

@RestController
public final class GetPerformanceController {
  private final GetPerformanceHandler handler;

  public GetPerformanceController(GetPerformanceHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/performances/{id}")
  public GetPerformanceResponse get(
      Authentication authentication, @PathVariable("id") UUID performanceId) {
    boolean privileged =
        authentication != null
            && authentication.getAuthorities().stream()
                .anyMatch(
                    a ->
                        "ROLE_ORGANIZER_ADMIN".equals(a.getAuthority())
                            || "ROLE_INTERNAL_SERVICE".equals(a.getAuthority()));
    return new GetPerformanceResponse(
        handler.handle(new GetPerformanceQuery(performanceId, privileged)).performance());
  }
}
