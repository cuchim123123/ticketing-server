package ticketing.catalog.modules.performance.presentation.http.configureticketcategory;

import jakarta.validation.Valid;
import java.net.URI;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.performance.application.commands.configureticketcategory.ConfigureTicketCategoryCommand;
import ticketing.catalog.modules.performance.application.commands.configureticketcategory.ConfigureTicketCategoryHandler;
import ticketing.catalog.modules.performance.application.commands.configureticketcategory.ConfigureTicketCategoryResult;

@RestController
public final class ConfigureTicketCategoryController {
  private final ConfigureTicketCategoryHandler handler;

  public ConfigureTicketCategoryController(ConfigureTicketCategoryHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/admin/performances/{id}/ticket-categories")
  public ResponseEntity<ConfigureTicketCategoryResponse> configure(
      @PathVariable("id") UUID performanceId,
      @Valid @RequestBody ConfigureTicketCategoryRequest req) {
    ConfigureTicketCategoryResult result =
        handler.handle(
            new ConfigureTicketCategoryCommand(
                performanceId, req.code(), req.name(), req.configuredCapacity()));
    return ResponseEntity.created(
            URI.create("/api/v1/admin/ticket-categories/" + result.categoryId()))
        .body(
            new ConfigureTicketCategoryResponse(
                result.categoryId(),
                result.performanceId(),
                result.code(),
                result.name(),
                result.configuredCapacity(),
                result.status(),
                result.version(),
                result.createdAt()));
  }
}
