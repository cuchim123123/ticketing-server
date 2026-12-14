package ticketing.booking.modules.booking.application.models;

import java.time.Instant;
import java.util.UUID;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.valueobjects.BookingLine;

/**
 * Pure canonical JSON payload builder for Booking integration events published to {@code
 * ticketing.booking.events.v1}. Every event carries complete projection fields ({@code customerId},
 * {@code bookingStatus}, {@code paymentStatus}, {@code fulfillmentStatus}, monotonic {@code
 * sourceVersion}) so downstream consumers never fabricate statuses or drop lifecycle updates.
 */
public final class BookingEventPayloadFactory {
  private BookingEventPayloadFactory() {}

  public static String buildCanonicalBookingEvent(
      Booking saved,
      Instant occurredAt,
      boolean includeLines,
      Instant availableVerifiedAt,
      UUID releaseAuthorizationId,
      String providerRefundReference,
      String reason) {
    return buildCanonicalBookingEvent(
        saved,
        occurredAt,
        includeLines,
        availableVerifiedAt,
        releaseAuthorizationId,
        providerRefundReference,
        reason,
        null);
  }

  public static String buildCanonicalBookingEvent(
      Booking saved,
      Instant occurredAt,
      boolean includeLines,
      Instant availableVerifiedAt,
      UUID releaseAuthorizationId,
      String providerRefundReference,
      String reason,
      Boolean stillSellable) {
    StringBuilder sb = new StringBuilder(512);
    sb.append("{\"bookingId\":\"").append(saved.id()).append('"');
    sb.append(",\"reservationId\":\"").append(saved.reservationId()).append('"');
    sb.append(",\"customerId\":\"").append(saved.customerId()).append('"');
    sb.append(",\"eventId\":\"").append(saved.eventId()).append('"');
    sb.append(",\"performanceId\":\"").append(saved.performanceId()).append('"');
    sb.append(",\"campaignId\":\"").append(saved.campaignId()).append('"');
    sb.append(",\"offerId\":\"").append(saved.offerId()).append('"');
    sb.append(",\"categoryId\":\"").append(saved.categoryId()).append('"');
    sb.append(",\"quantity\":").append(saved.quantity());
    sb.append(",\"amountMinor\":").append(saved.totalAmountMinor());
    sb.append(",\"amountMinorUnits\":").append(saved.totalAmountMinor());
    sb.append(",\"totalAmountMinorUnits\":").append(saved.totalAmountMinor());
    sb.append(",\"currency\":\"").append(escapeJson(saved.currency())).append('"');
    sb.append(",\"bookingStatus\":\"").append(saved.bookingStatus().name()).append('"');
    sb.append(",\"paymentStatus\":\"").append(saved.paymentStatus().name()).append('"');
    sb.append(",\"fulfillmentStatus\":\"").append(saved.fulfillmentStatus().name()).append('"');
    sb.append(",\"status\":\"").append(saved.bookingStatus().name()).append('"');
    sb.append(",\"checkoutDeadline\":\"").append(saved.checkoutDeadline()).append('"');
    sb.append(",\"sourceVersion\":").append(saved.version() + 1L);
    sb.append(",\"occurredAt\":\"").append(occurredAt).append('"');
    if (availableVerifiedAt != null) {
      sb.append(",\"availableVerifiedAt\":\"").append(availableVerifiedAt).append('"');
    }
    if (releaseAuthorizationId != null) {
      sb.append(",\"releaseAuthorizationId\":\"").append(releaseAuthorizationId).append('"');
    }
    if (stillSellable != null) {
      sb.append(",\"stillSellable\":").append(stillSellable);
    }
    if (providerRefundReference != null) {
      sb.append(",\"providerRefundReference\":\"")
          .append(escapeJson(providerRefundReference))
          .append('"');
    }
    if (reason != null && !reason.isBlank()) {
      sb.append(",\"reason\":\"").append(escapeJson(reason)).append('"');
    }
    if (includeLines) {
      sb.append(",\"lines\":");
      appendLinesJson(sb, saved);
    }
    sb.append('}');
    return sb.toString();
  }

  public static void appendLinesJson(StringBuilder sb, Booking saved) {
    sb.append('[');
    boolean first = true;
    for (BookingLine line : saved.lines()) {
      if (!first) {
        sb.append(',');
      }
      first = false;
      sb.append("{\"lineIndex\":")
          .append(line.lineIndex())
          .append(",\"offerId\":\"")
          .append(line.offerId())
          .append("\",\"categoryId\":\"")
          .append(line.categoryId())
          .append("\",\"quantity\":")
          .append(line.quantity())
          .append(",\"unitPriceMinor\":")
          .append(line.unitPriceMinor())
          .append(",\"lineTotalMinor\":")
          .append(line.lineTotalMinor())
          .append(",\"currency\":\"")
          .append(escapeJson(line.currency()))
          .append("\"}");
    }
    sb.append(']');
  }

  public static String escapeJson(String raw) {
    if (raw == null) {
      return "";
    }
    StringBuilder out = new StringBuilder(raw.length() + 8);
    for (int i = 0; i < raw.length(); i++) {
      char c = raw.charAt(i);
      switch (c) {
        case '\\' -> out.append("\\\\");
        case '"' -> out.append("\\\"");
        case '\n' -> out.append("\\n");
        case '\r' -> out.append("\\r");
        case '\t' -> out.append("\\t");
        default -> {
          if (c >= 0x20) {
            out.append(c);
          }
        }
      }
    }
    return out.toString();
  }
}
