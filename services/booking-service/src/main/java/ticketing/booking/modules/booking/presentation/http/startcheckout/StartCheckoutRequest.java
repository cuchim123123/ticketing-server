package ticketing.booking.modules.booking.presentation.http.startcheckout;

import java.util.UUID;

public record StartCheckoutRequest(UUID paymentSessionId) {}
