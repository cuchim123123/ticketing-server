package ticketing.admission.modules.waitingroom.presentation.http.openwaitingroom;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.util.UUID;

public record OpenWaitingRoomRequest(
    @NotNull UUID campaignId,
    @NotBlank String queueOrderPolicy,
    Instant prequeueOpensAt,
    @NotNull Instant salesStartsAt,
    @NotNull Instant salesEndsAt,
    Integer permitTtlSeconds) {}
