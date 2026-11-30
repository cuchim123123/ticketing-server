package ticketing.payment.modules.payment.application.commands.closeinitiationgate;

import java.util.UUID;

public record CloseInitiationGateCommand(UUID bookingId, String reason) {}
