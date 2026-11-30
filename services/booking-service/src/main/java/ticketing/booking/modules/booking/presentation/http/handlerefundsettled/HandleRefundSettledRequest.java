package ticketing.booking.modules.booking.presentation.http.handlerefundsettled;

import java.util.UUID;

public record HandleRefundSettledRequest(
    UUID messageId, UUID operationId, String providerRefundReference) {}
