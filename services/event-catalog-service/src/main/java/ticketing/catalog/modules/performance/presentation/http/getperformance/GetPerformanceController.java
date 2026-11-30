package ticketing.catalog.modules.performance.presentation.http.getperformance;

import java.util.Objects;
import java.util.UUID;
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
  public GetPerformanceResponse get(@PathVariable("id") UUID performanceId) {
    return new GetPerformanceResponse(
        handler.handle(new GetPerformanceQuery(performanceId)).performance());
  }
}
