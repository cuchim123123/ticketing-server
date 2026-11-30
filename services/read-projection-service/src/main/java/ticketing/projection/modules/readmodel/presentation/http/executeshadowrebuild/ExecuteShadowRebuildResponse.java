package ticketing.projection.modules.readmodel.presentation.http.executeshadowrebuild;

public record ExecuteShadowRebuildResponse(
    long previousGeneration,
    long newActiveGeneration,
    int publicEventCount,
    int publicCampaignCount,
    int privacyPurgedCount) {}
