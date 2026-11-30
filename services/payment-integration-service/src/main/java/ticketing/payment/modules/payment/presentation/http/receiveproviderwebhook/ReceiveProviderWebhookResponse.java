package ticketing.payment.modules.payment.presentation.http.receiveproviderwebhook;

public record ReceiveProviderWebhookResponse(
    String providerCode, String providerEventId, boolean duplicate, boolean quarantined) {}
