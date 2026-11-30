package ticketing.catalog.modules.performance.presentation.http.validatecatalogtarget;

import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.performance.application.models.CatalogValidationView;
import ticketing.catalog.modules.performance.application.queries.validatecatalogtarget.ValidateCatalogTargetHandler;
import ticketing.catalog.modules.performance.application.queries.validatecatalogtarget.ValidateCatalogTargetQuery;

@RestController
public final class ValidateCatalogTargetController {
  private final ValidateCatalogTargetHandler handler;

  public ValidateCatalogTargetController(ValidateCatalogTargetHandler handler) {
    this.handler = handler;
  }

  @GetMapping("/api/v1/internal/performances/{performanceId}/categories/{categoryId}/validate")
  public ResponseEntity<ValidateCatalogTargetResponse> validate(
      @PathVariable UUID performanceId, @PathVariable UUID categoryId) {
    CatalogValidationView target =
        handler.handle(new ValidateCatalogTargetQuery(performanceId, categoryId)).target();
    return ResponseEntity.ok(
        new ValidateCatalogTargetResponse(
            target.valid(),
            target.eventId(),
            target.performanceId(),
            target.categoryId(),
            target.performanceStatus(),
            target.categoryStatus(),
            target.configuredCapacity(),
            target.lastSellableAt(),
            target.checkInOpensAt(),
            target.checkInClosesAt(),
            target.cancellationEnabled(),
            target.cancellationDeadline()));
  }
}
