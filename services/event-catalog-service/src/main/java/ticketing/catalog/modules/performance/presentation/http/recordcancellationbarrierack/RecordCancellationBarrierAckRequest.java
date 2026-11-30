package ticketing.catalog.modules.performance.presentation.http.recordcancellationbarrierack;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record RecordCancellationBarrierAckRequest(
    @NotBlank String participant,
    @NotNull UUID messageId,
    UUID operationId,
    @Min(0) int sealedReservationCount) {}
