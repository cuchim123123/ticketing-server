package ticketing.projection.modules.readmodel.application.commands.executeshadowrebuild;

public record ExecuteShadowRebuildResult(
    long previousGeneration,
    long newActiveGeneration,
    int publicEventCount,
    int publicCampaignCount,
    int privacyPurgedCount) {}
