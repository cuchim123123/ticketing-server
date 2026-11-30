package ticketing.ticketing.modules.ticket.presentation.http.closeperformancegate;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateCommand;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateResult;

@RestController
public final class ClosePerformanceGateController {
  private final ClosePerformanceGateHandler handler;

  public ClosePerformanceGateController(ClosePerformanceGateHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/performance-gates/{performanceId}/close")
  public ResponseEntity<ClosePerformanceGateResponse> close(
      @PathVariable UUID performanceId,
      @RequestBody(required = false) ClosePerformanceGateRequest request) {
    ClosePerformanceGateResult res =
        handler.handle(
            new ClosePerformanceGateCommand(
                performanceId,
                request == null ? null : request.messageId(),
                request == null ? null : request.operationId(),
                request == null ? null : request.reason()));
    return ResponseEntity.ok(
        new ClosePerformanceGateResponse(
            res.performanceId(),
            res.gateStatus(),
            res.blockedEntitlements(),
            res.blockedTickets(),
            res.updatedAt()));
  }
}
