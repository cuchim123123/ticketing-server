package ticketing.ticketing.modules.ticket.presentation.http.redeemticket;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record RedeemTicketRequest(@NotBlank String credentialJws, @NotNull UUID performanceId) {}
