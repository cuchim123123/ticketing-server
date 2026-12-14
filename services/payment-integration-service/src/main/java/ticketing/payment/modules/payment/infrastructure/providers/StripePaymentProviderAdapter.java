package ticketing.payment.modules.payment.infrastructure.providers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import ticketing.payment.modules.payment.application.exceptions.WebhookVerificationException;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentProviderCapabilities;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderOutcomeClassification;

/**
 * ADR-05 real Stripe card-only PaymentIntent adapter with two-step manual confirmation
 * (confirm=false create -> durable bind -> server-side confirm without hardcoded test cards),
 * authenticated Payment Egress Gateway support, multi-v1 Stripe-Signature HMAC-SHA256 verification,
 * and conservative collectibility classification (HTTP 402 / payment_intent.payment_failed stays
 * PENDING until explicit POST /cancel returns canceled).
 */
public final class StripePaymentProviderAdapter implements PaymentProviderPort {
  private static final ProviderCode CODE = ProviderCode.of("STRIPE");
  private static final Duration TIMEOUT = Duration.ofSeconds(10);
  private static final Set<String> TRACKED_PAYMENT_INTENT_EVENTS =
      Set.of(
          "payment_intent.succeeded",
          "payment_intent.canceled",
          "payment_intent.payment_failed",
          "payment_intent.processing",
          "payment_intent.requires_action");

  private final String secretKey;
  private final String webhookSigningSecret;
  private final String apiBaseUrl;
  private final String egressGatewayUrl;
  private final String egressAuthToken;
  private final long webhookToleranceSeconds;
  private final boolean enabled;
  private final HttpClient httpClient;
  private final ObjectMapper objectMapper;

  public StripePaymentProviderAdapter(
      String secretKey,
      String webhookSigningSecret,
      String apiBaseUrl,
      String egressGatewayUrl,
      long webhookToleranceSeconds,
      ObjectMapper objectMapper) {
    this(
        secretKey,
        webhookSigningSecret,
        apiBaseUrl,
        egressGatewayUrl,
        "",
        webhookToleranceSeconds,
        objectMapper);
  }

  public StripePaymentProviderAdapter(
      String secretKey,
      String webhookSigningSecret,
      String apiBaseUrl,
      String egressGatewayUrl,
      String egressAuthToken,
      long webhookToleranceSeconds,
      ObjectMapper objectMapper) {
    this.secretKey = secretKey == null ? "" : secretKey.trim();
    this.webhookSigningSecret = webhookSigningSecret == null ? "" : webhookSigningSecret.trim();
    this.apiBaseUrl =
        apiBaseUrl == null || apiBaseUrl.isBlank()
            ? "https://api.stripe.com"
            : stripTrailingSlash(apiBaseUrl.trim());
    this.egressGatewayUrl =
        egressGatewayUrl == null || egressGatewayUrl.isBlank()
            ? ""
            : stripTrailingSlash(egressGatewayUrl.trim());
    this.egressAuthToken = egressAuthToken == null ? "" : egressAuthToken.trim();
    this.webhookToleranceSeconds = webhookToleranceSeconds > 0 ? webhookToleranceSeconds : 300L;
    this.enabled = !this.secretKey.isBlank();
    this.httpClient =
        HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  @Override
  public PaymentProviderCapabilities capabilities() {
    return new PaymentProviderCapabilities(
        CODE,
        "Stripe (Card PaymentIntents)",
        enabled,
        Set.of("USD", "VND", "EUR", "GBP", "SGD"),
        true,
        true,
        true,
        true,
        true);
  }

  @Override
  public ProviderInitiationOutcome initiateCharge(ProviderInitiationRequest request) {
    ensureEnabled();
    String form =
        "amount="
            + request.amount().amountMinorUnits()
            + "&currency="
            + encode(request.amount().currency().toLowerCase(Locale.ROOT))
            + "&confirm=false"
            + "&payment_method_types[]="
            + encode("card")
            + "&metadata[booking_id]="
            + encode(request.bookingId().toString())
            + "&metadata[attempt_id]="
            + encode(request.attemptId().toString());
    try {
      ProviderHttpResult resp =
          sendStripePost("/v1/payment_intents", form, request.idempotencyKey());
      if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
        JsonNode json = objectMapper.readTree(resp.body());
        String intentId = json.path("id").asText(null);
        String clientSecret = json.path("client_secret").asText(null);
        String status = json.path("status").asText("");
        return new ProviderInitiationOutcome(
            classifyPaymentIntentStatus(status), intentId, null, clientSecret, status);
      }
      if (resp.statusCode() == 400) {
        return new ProviderInitiationOutcome(
            ProviderOutcomeClassification.DEFINITIVELY_FAILED, null, null, null, "STRIPE_HTTP_400");
      }
      return new ProviderInitiationOutcome(
          ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND,
          null,
          null,
          null,
          "STRIPE_HTTP_" + resp.statusCode());
    } catch (IOException | InterruptedException ex) {
      if (ex instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      return new ProviderInitiationOutcome(
          ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND,
          null,
          null,
          null,
          "STRIPE_TRANSPORT_ERROR");
    }
  }

  @Override
  public ProviderStatusOutcome confirmCharge(
      String providerReference, String paymentMethodId, String confirmIdempotencyKey) {
    ensureEnabled();
    if (providerReference == null || providerReference.isBlank()) {
      return new ProviderStatusOutcome(
          ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND, null, "MISSING_PROVIDER_REF");
    }
    String formBody =
        paymentMethodId != null && !paymentMethodId.isBlank()
            ? "payment_method=" + encode(paymentMethodId.trim())
            : "";
    try {
      ProviderHttpResult resp =
          sendStripePost(
              "/v1/payment_intents/" + encode(providerReference) + "/confirm",
              formBody,
              confirmIdempotencyKey);
      if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
        JsonNode json = objectMapper.readTree(resp.body());
        String status = json.path("status").asText("");
        return new ProviderStatusOutcome(
            classifyPaymentIntentStatus(status), json.path("id").asText(providerReference), status);
      }
      if (resp.statusCode() == 402) {
        // Stripe PaymentIntent remains collectible (status=requires_payment_method) after a card
        // decline until explicitly canceled via POST /v1/payment_intents/{id}/cancel!
        return new ProviderStatusOutcome(
            ProviderOutcomeClassification.PENDING,
            providerReference,
            "STRIPE_CARD_DECLINED_REQUIRES_CANCEL");
      }
      return new ProviderStatusOutcome(
          ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND,
          providerReference,
          "STRIPE_HTTP_" + resp.statusCode());
    } catch (IOException | InterruptedException ex) {
      if (ex instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      return new ProviderStatusOutcome(
          ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND,
          providerReference,
          "STRIPE_TRANSPORT_ERROR");
    }
  }

  @Override
  public ProviderStatusOutcome queryStatus(String providerReference, String idempotencyKey) {
    ensureEnabled();
    if (providerReference == null || providerReference.isBlank()) {
      return new ProviderStatusOutcome(
          ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND, null, "MISSING_PROVIDER_REF");
    }
    try {
      ProviderHttpResult resp = sendStripeGet("/v1/payment_intents/" + encode(providerReference));
      if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
        JsonNode json = objectMapper.readTree(resp.body());
        String status = json.path("status").asText("");
        return new ProviderStatusOutcome(
            classifyPaymentIntentStatus(status), json.path("id").asText(providerReference), status);
      }
      // CV-08/18/19: 404 or 5xx MUST classify as UNKNOWN_OR_NOT_FOUND, NEVER definitively failed!
      return new ProviderStatusOutcome(
          ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND,
          providerReference,
          "STRIPE_HTTP_" + resp.statusCode());
    } catch (IOException | InterruptedException ex) {
      if (ex instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      return new ProviderStatusOutcome(
          ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND,
          providerReference,
          "STRIPE_TRANSPORT_ERROR");
    }
  }

  @Override
  public ProviderCancelOutcome cancelCharge(String providerReference, String idempotencyKey) {
    ensureEnabled();
    if (providerReference == null || providerReference.isBlank()) {
      return new ProviderCancelOutcome(
          ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND, null, "MISSING_PROVIDER_REF");
    }
    try {
      ProviderHttpResult resp =
          sendStripePost(
              "/v1/payment_intents/" + encode(providerReference) + "/cancel", "", idempotencyKey);
      if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
        JsonNode json = objectMapper.readTree(resp.body());
        String status = json.path("status").asText("");
        return new ProviderCancelOutcome(
            classifyPaymentIntentStatus(status), json.path("id").asText(providerReference), status);
      }
      return new ProviderCancelOutcome(
          ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND,
          providerReference,
          "STRIPE_HTTP_" + resp.statusCode());
    } catch (IOException | InterruptedException ex) {
      if (ex instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      return new ProviderCancelOutcome(
          ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND,
          providerReference,
          "STRIPE_TRANSPORT_ERROR");
    }
  }

  @Override
  public ProviderRefundOutcome refundCharge(ProviderRefundRequest request) {
    ensureEnabled();
    String form =
        "payment_intent="
            + encode(request.providerReference())
            + "&amount="
            + request.amount().amountMinorUnits();
    try {
      ProviderHttpResult resp = sendStripePost("/v1/refunds", form, request.idempotencyKey());
      if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
        JsonNode json = objectMapper.readTree(resp.body());
        String status = json.path("status").asText("");
        String refundRef = json.path("id").asText(null);
        boolean confirmed = "succeeded".equalsIgnoreCase(status);
        boolean pending = "pending".equalsIgnoreCase(status);
        return new ProviderRefundOutcome(confirmed, pending, refundRef, status);
      }
      return new ProviderRefundOutcome(false, true, null, "STRIPE_HTTP_" + resp.statusCode());
    } catch (IOException | InterruptedException ex) {
      if (ex instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      return new ProviderRefundOutcome(false, true, null, "STRIPE_TRANSPORT_ERROR");
    }
  }

  @Override
  public ProviderRefundOutcome queryRefundStatus(
      String providerRefundReference, String idempotencyKey) {
    ensureEnabled();
    if (providerRefundReference == null || providerRefundReference.isBlank()) {
      return new ProviderRefundOutcome(false, true, null, "MISSING_REFUND_REF");
    }
    try {
      ProviderHttpResult resp = sendStripeGet("/v1/refunds/" + encode(providerRefundReference));
      if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
        JsonNode json = objectMapper.readTree(resp.body());
        String status = json.path("status").asText("");
        String refundRef = json.path("id").asText(providerRefundReference);
        boolean confirmed = "succeeded".equalsIgnoreCase(status);
        boolean pending =
            "pending".equalsIgnoreCase(status) || "requires_action".equalsIgnoreCase(status);
        return new ProviderRefundOutcome(confirmed, pending, refundRef, status);
      }
      return new ProviderRefundOutcome(
          false, true, providerRefundReference, "STRIPE_HTTP_" + resp.statusCode());
    } catch (IOException | InterruptedException ex) {
      if (ex instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      return new ProviderRefundOutcome(
          false, true, providerRefundReference, "STRIPE_TRANSPORT_ERROR");
    }
  }

  @Override
  public VerifiedWebhookEvent verifyAndParseWebhook(
      String rawBody, Map<String, String> headers, Instant receivedAt) {
    if (webhookSigningSecret.isBlank()) {
      throw new WebhookVerificationException("Stripe webhook signing secret is not configured");
    }
    String sigHeader = findHeaderIgnoreCase(headers, "Stripe-Signature");
    if (sigHeader == null || sigHeader.isBlank()) {
      throw new WebhookVerificationException("Missing Stripe-Signature header");
    }
    long timestamp = -1L;
    List<String> v1Signatures = new ArrayList<>();
    for (String part : sigHeader.split(",")) {
      String trimmed = part.trim();
      if (trimmed.startsWith("t=")) {
        try {
          timestamp = Long.parseLong(trimmed.substring(2));
        } catch (NumberFormatException ex) {
          throw new WebhookVerificationException("Invalid Stripe-Signature timestamp");
        }
      } else if (trimmed.startsWith("v1=")) {
        String sig = trimmed.substring(3).trim();
        if (!sig.isBlank()) {
          v1Signatures.add(sig);
        }
      }
    }
    if (timestamp <= 0 || v1Signatures.isEmpty()) {
      throw new WebhookVerificationException("Malformed Stripe-Signature header");
    }
    long skew = Math.abs(receivedAt.getEpochSecond() - timestamp);
    if (skew > webhookToleranceSeconds) {
      throw new WebhookVerificationException("Stripe webhook timestamp outside replay tolerance");
    }
    String signedPayload = timestamp + "." + rawBody;
    String expectedHex = computeHmacSha256Hex(webhookSigningSecret, signedPayload);
    byte[] expectedBytes = expectedHex.getBytes(StandardCharsets.UTF_8);
    boolean matched = false;
    for (String candidate : v1Signatures) {
      if (MessageDigest.isEqual(
          expectedBytes, candidate.toLowerCase(Locale.ROOT).getBytes(StandardCharsets.UTF_8))) {
        matched = true;
        break;
      }
    }
    if (!matched) {
      throw new WebhookVerificationException("Invalid Stripe webhook HMAC signature");
    }
    try {
      JsonNode root = objectMapper.readTree(rawBody);
      String eventId = root.path("id").asText("");
      String type = root.path("type").asText("");
      if (eventId.isBlank()) {
        throw new WebhookVerificationException("Webhook missing event id");
      }
      JsonNode obj = root.path("data").path("object");
      String intentId = obj.path("id").asText(null);
      String attemptRaw = obj.path("metadata").path("attempt_id").asText("");
      if (!TRACKED_PAYMENT_INTENT_EVENTS.contains(type)) {
        return new VerifiedWebhookEvent(
            eventId, null, intentId, ProviderOutcomeClassification.PENDING, type, true);
      }
      if (attemptRaw.isBlank()) {
        throw new WebhookVerificationException("Webhook missing metadata.attempt_id");
      }
      ProviderOutcomeClassification classification =
          switch (type) {
            case "payment_intent.succeeded" -> ProviderOutcomeClassification.CONFIRMED_COLLECTED;
            case "payment_intent.canceled" -> ProviderOutcomeClassification.DEFINITIVELY_CANCELLED;
            // Stripe payment_intent.payment_failed leaves PaymentIntent collectible until canceled!
            case "payment_intent.payment_failed",
                "payment_intent.processing",
                "payment_intent.requires_action" ->
                ProviderOutcomeClassification.PENDING;
            default -> ProviderOutcomeClassification.PENDING;
          };
      return new VerifiedWebhookEvent(
          eventId, UUID.fromString(attemptRaw), intentId, classification, type, false);
    } catch (WebhookVerificationException ex) {
      throw ex;
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      throw new WebhookVerificationException("Failed to parse Stripe webhook payload");
    }
  }

  private record ProviderHttpResult(int statusCode, String body) {}

  private ProviderHttpResult sendStripePost(String path, String formBody, String idempotencyKey)
      throws IOException, InterruptedException {
    return sendStripe("POST", path, formBody, idempotencyKey);
  }

  private ProviderHttpResult sendStripeGet(String path) throws IOException, InterruptedException {
    return sendStripe("GET", path, "", null);
  }

  private ProviderHttpResult sendStripe(
      String method, String path, String formBody, String idempotencyKey)
      throws IOException, InterruptedException {
    String targetUrl = apiBaseUrl + path;
    if (!egressGatewayUrl.isBlank()) {
      Map<String, String> fwdHeaders = new java.util.LinkedHashMap<>();
      fwdHeaders.put("Authorization", "Bearer " + secretKey);
      if ("POST".equals(method)) {
        fwdHeaders.put("Content-Type", "application/x-www-form-urlencoded");
      }
      if (idempotencyKey != null && !idempotencyKey.isBlank()) {
        fwdHeaders.put("Idempotency-Key", idempotencyKey);
      }
      Map<String, Object> envelope = new java.util.LinkedHashMap<>();
      envelope.put("providerCode", "STRIPE");
      envelope.put("method", method);
      envelope.put("targetUrl", targetUrl);
      envelope.put("headers", fwdHeaders);
      envelope.put("body", formBody == null ? "" : formBody);
      envelope.put("timeoutMs", (int) TIMEOUT.toMillis());
      HttpRequest.Builder reqBuilder =
          HttpRequest.newBuilder(URI.create(egressGatewayUrl + "/api/v1/internal/egress/forward"))
              .timeout(TIMEOUT.plusSeconds(3))
              .header("Content-Type", "application/json");
      if (!egressAuthToken.isBlank()) {
        reqBuilder.header("X-Internal-Egress-Token", egressAuthToken);
      }
      HttpRequest req =
          reqBuilder
              .POST(
                  HttpRequest.BodyPublishers.ofString(
                      objectMapper.writeValueAsString(envelope), StandardCharsets.UTF_8))
              .build();
      HttpResponse<String> resp =
          httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
      if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
        JsonNode wrapped = objectMapper.readTree(resp.body());
        return new ProviderHttpResult(
            wrapped.path("statusCode").asInt(502), wrapped.path("body").asText(""));
      }
      return new ProviderHttpResult(resp.statusCode(), resp.body());
    }

    HttpRequest.Builder req =
        HttpRequest.newBuilder(URI.create(targetUrl))
            .timeout(TIMEOUT)
            .header("Authorization", "Bearer " + secretKey);
    if ("POST".equals(method)) {
      req.header("Content-Type", "application/x-www-form-urlencoded")
          .POST(HttpRequest.BodyPublishers.ofString(formBody, StandardCharsets.UTF_8));
    } else {
      req.GET();
    }
    if (idempotencyKey != null && !idempotencyKey.isBlank()) {
      req.header("Idempotency-Key", idempotencyKey);
    }
    HttpResponse<String> resp =
        httpClient.send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    return new ProviderHttpResult(resp.statusCode(), resp.body());
  }

  private void ensureEnabled() {
    if (!enabled) {
      throw new IllegalStateException(
          "Stripe provider is disabled because STRIPE_SECRET_KEY is not configured");
    }
  }

  private static ProviderOutcomeClassification classifyPaymentIntentStatus(String status) {
    if (status == null) {
      return ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND;
    }
    return switch (status.toLowerCase(Locale.ROOT)) {
      case "succeeded" -> ProviderOutcomeClassification.CONFIRMED_COLLECTED;
      case "canceled" -> ProviderOutcomeClassification.DEFINITIVELY_CANCELLED;
      case "requires_payment_method", "requires_confirmation", "requires_action", "processing" ->
          ProviderOutcomeClassification.PENDING;
      default -> ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND;
    };
  }

  private static String findHeaderIgnoreCase(Map<String, String> headers, String name) {
    if (headers == null) {
      return null;
    }
    for (Map.Entry<String, String> entry : headers.entrySet()) {
      if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(name)) {
        return entry.getValue();
      }
    }
    return null;
  }

  public static String computeHmacSha256Hex(String secret, String message) {
    try {
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
      return HexFormat.of().formatHex(mac.doFinal(message.getBytes(StandardCharsets.UTF_8)));
    } catch (GeneralSecurityException ex) {
      throw new IllegalStateException("HMAC-SHA256 failure", ex);
    }
  }

  private static String encode(String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8);
  }

  private static String stripTrailingSlash(String raw) {
    return raw.endsWith("/") ? raw.substring(0, raw.length() - 1) : raw;
  }
}
