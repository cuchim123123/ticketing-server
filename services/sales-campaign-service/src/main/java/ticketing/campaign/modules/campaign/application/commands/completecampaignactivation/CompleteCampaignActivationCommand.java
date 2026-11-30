package ticketing.campaign.modules.campaign.application.commands.completecampaignactivation;

import java.util.UUID;

public record CompleteCampaignActivationCommand(
    UUID campaignId, long revision, String participant, UUID messageId, UUID operationId) {}
