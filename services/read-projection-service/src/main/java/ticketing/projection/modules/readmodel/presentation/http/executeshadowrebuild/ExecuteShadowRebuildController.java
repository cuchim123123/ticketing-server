package ticketing.projection.modules.readmodel.presentation.http.executeshadowrebuild;

import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.projection.modules.readmodel.application.commands.executeshadowrebuild.ExecuteShadowRebuildCommand;
import ticketing.projection.modules.readmodel.application.commands.executeshadowrebuild.ExecuteShadowRebuildHandler;
import ticketing.projection.modules.readmodel.application.commands.executeshadowrebuild.ExecuteShadowRebuildResult;

@RestController
public final class ExecuteShadowRebuildController {
  private final ExecuteShadowRebuildHandler handler;

  public ExecuteShadowRebuildController(ExecuteShadowRebuildHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/projections/rebuild")
  public ResponseEntity<ExecuteShadowRebuildResponse> rebuild(
      @RequestBody ExecuteShadowRebuildRequest request) {
    ExecuteShadowRebuildResult res =
        handler.handle(
            new ExecuteShadowRebuildCommand(
                request.baselineEvents(),
                request.baselineCampaigns(),
                request.concurrentDeltaCampaigns()));
    return ResponseEntity.ok(
        new ExecuteShadowRebuildResponse(
            res.previousGeneration(),
            res.newActiveGeneration(),
            res.publicEventCount(),
            res.publicCampaignCount(),
            res.privacyPurgedCount()));
  }
}
