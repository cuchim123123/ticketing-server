package ticketing.ticketing.modules.ticket.presentation.http.registerperformancegate;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateCommand;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateResult;

@RestController
public final class RegisterPerformanceGateController {
  private final RegisterPerformanceGateHandler handler;

  public RegisterPerformanceGateController(RegisterPerformanceGateHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/performance-gates")
  public ResponseEntity<RegisterPerformanceGateResponse> register(
      @Valid @RequestBody RegisterPerformanceGateRequest request) {
    RegisterPerformanceGateResult res =
        handler.handle(
            new RegisterPerformanceGateCommand(
                request.performanceId(),
                request.checkInOpensAt(),
                request.checkInClosesAt(),
                request.cancellationEnabled(),
                request.cancellationDeadline()));
    return ResponseEntity.ok(
        new RegisterPerformanceGateResponse(
            res.performanceId(),
            res.gateStatus(),
            res.checkInOpensAt(),
            res.checkInClosesAt(),
            res.updatedAt()));
  }
}
