package ticketing.booking.modules.booking.application.commands.withdrawunpaidbooking;

import java.time.Instant;
import java.util.UUID;

public record WithdrawUnpaidBookingResult(
    UUID bookingId,
    String bookingStatus,
    String recordedIntentType,
    Instant intentRecordedAt,
    boolean waitingForReleaseAuthorization) {}
