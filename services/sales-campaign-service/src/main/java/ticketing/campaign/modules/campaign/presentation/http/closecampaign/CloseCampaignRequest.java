package ticketing.campaign.modules.campaign.presentation.http.closecampaign;

import java.util.UUID;

public record CloseCampaignRequest(String reason, UUID operationId) {}
