package ticketing.payment.modules.payment.application.commands.receiveproviderwebhook;

public record ReceiveProviderWebhookResult(
    String providerCode, String providerEventId, boolean duplicate, boolean quarantined) {}
