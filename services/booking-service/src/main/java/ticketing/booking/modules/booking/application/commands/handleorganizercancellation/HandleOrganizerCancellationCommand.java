package ticketing.booking.modules.booking.application.commands.handleorganizercancellation;

import java.util.UUID;

public record HandleOrganizerCancellationCommand(
    UUID performanceId, UUID messageId, UUID operationId, String reason) {}
