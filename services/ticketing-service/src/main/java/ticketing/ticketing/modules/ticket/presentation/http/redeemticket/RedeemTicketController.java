package ticketing.ticketing.modules.ticket.presentation.http.redeemticket;

import jakarta.validation.Valid;
import java.security.Principal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.ticketing.modules.ticket.application.commands.redeemticket.RedeemTicketCommand;
import ticketing.ticketing.modules.ticket.application.commands.redeemticket.RedeemTicketHandler;
import ticketing.ticketing.modules.ticket.application.commands.redeemticket.RedeemTicketResult;

@RestController
public final class RedeemTicketController {
  private final RedeemTicketHandler handler;

  public RedeemTicketController(RedeemTicketHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/gate/check-in")
  public ResponseEntity<RedeemTicketResponse> checkIn(
      @Valid @RequestBody RedeemTicketRequest request, Principal principal) {
    RedeemTicketResult res =
        handler.handle(
            new RedeemTicketCommand(
                request.credentialJws(),
                request.performanceId(),
                UUID.fromString(principal.getName())));
    return ResponseEntity.ok(
        new RedeemTicketResponse(
            res.admitted(),
            res.outcomeCode(),
            res.ticketId(),
            res.bookingId(),
            res.performanceId(),
            res.evaluatedAt()));
  }
}
