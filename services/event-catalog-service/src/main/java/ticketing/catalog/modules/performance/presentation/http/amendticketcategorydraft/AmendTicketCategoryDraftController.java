package ticketing.catalog.modules.performance.presentation.http.amendticketcategorydraft;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.performance.application.commands.amendticketcategorydraft.AmendTicketCategoryDraftCommand;
import ticketing.catalog.modules.performance.application.commands.amendticketcategorydraft.AmendTicketCategoryDraftHandler;
import ticketing.catalog.modules.performance.application.commands.amendticketcategorydraft.AmendTicketCategoryDraftResult;

@RestController
public final class AmendTicketCategoryDraftController {
  private final AmendTicketCategoryDraftHandler handler;

  public AmendTicketCategoryDraftController(AmendTicketCategoryDraftHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PatchMapping("/api/v1/admin/ticket-categories/{id}")
  public AmendTicketCategoryDraftResponse amend(
      @PathVariable("id") UUID categoryId,
      @Valid @RequestBody AmendTicketCategoryDraftRequest req) {
    AmendTicketCategoryDraftResult result =
        handler.handle(
            new AmendTicketCategoryDraftCommand(
                categoryId, req.name(), req.configuredCapacity(), req.status()));
    return new AmendTicketCategoryDraftResponse(
        result.categoryId(),
        result.performanceId(),
        result.code(),
        result.name(),
        result.configuredCapacity(),
        result.status(),
        result.version(),
        result.updatedAt());
  }
}
