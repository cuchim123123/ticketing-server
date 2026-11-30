package ticketing.ticketing.modules.ticket.presentation.http.redeemticket;

import jakarta.validation.constraints.NotBlank;
import java.util.UUID;

public record RedeemTicketRequest(@NotBlank String credentialJws, UUID performanceId) {}
