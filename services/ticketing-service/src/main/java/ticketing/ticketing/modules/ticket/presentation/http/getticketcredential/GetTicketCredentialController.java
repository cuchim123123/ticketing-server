package ticketing.ticketing.modules.ticket.presentation.http.getticketcredential;

import java.security.Principal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.ticketing.modules.ticket.application.queries.getticketcredential.GetTicketCredentialHandler;
import ticketing.ticketing.modules.ticket.application.queries.getticketcredential.GetTicketCredentialQuery;

@RestController
public final class GetTicketCredentialController {
  private final GetTicketCredentialHandler handler;

  public GetTicketCredentialController(GetTicketCredentialHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/tickets/{ticketId}/credential")
  public ResponseEntity<GetTicketCredentialResponse> getCredential(
      @PathVariable UUID ticketId, Principal principal) {
    var res =
        handler.handle(
            new GetTicketCredentialQuery(ticketId, UUID.fromString(principal.getName())));
    return ResponseEntity.ok()
        .cacheControl(CacheControl.noStore().cachePrivate())
        .body(new GetTicketCredentialResponse(res.credential()));
  }
}
