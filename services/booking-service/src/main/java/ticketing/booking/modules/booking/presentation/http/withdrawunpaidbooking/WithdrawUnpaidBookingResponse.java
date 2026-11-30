package ticketing.booking.modules.booking.presentation.http.withdrawunpaidbooking;

import java.time.Instant;
import java.util.UUID;

public record WithdrawUnpaidBookingResponse(
    UUID bookingId,
    String bookingStatus,
    String recordedIntentType,
    Instant intentRecordedAt,
    boolean waitingForReleaseAuthorization) {}
