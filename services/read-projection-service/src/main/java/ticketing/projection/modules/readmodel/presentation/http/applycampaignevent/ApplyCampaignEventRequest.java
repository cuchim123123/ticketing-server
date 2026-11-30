package ticketing.projection.modules.readmodel.presentation.http.applycampaignevent;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record ApplyCampaignEventRequest(
    UUID eventId,
    @NotNull UUID campaignId,
    @NotNull UUID catalogEventId,
    @NotBlank String name,
    @NotBlank String visibility,
    @NotBlank String status,
    long revision) {}
