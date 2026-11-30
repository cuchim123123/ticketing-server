package ticketing.campaign.modules.campaign.presentation.http.completecampaignactivation;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record CompleteCampaignActivationRequest(
    @Min(1) long revision,
    @NotBlank String participant,
    @NotNull UUID messageId,
    UUID operationId) {}
