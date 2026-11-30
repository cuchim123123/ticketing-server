package ticketing.inventoryreservation.configuration;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import java.time.Instant;
import java.util.Map;
import java.util.regex.Pattern;
import org.springframework.boot.logging.structured.StructuredLogFormatter;

public final class RedactingJsonLogFormatter implements StructuredLogFormatter<ILoggingEvent> {
  private static final String REDACTED = "[REDACTED]";
  private static final Pattern BEARER_PATTERN =
      Pattern.compile("(?i)\\bBearer\\s+[A-Za-z0-9._~+/=-]+");
  private static final Pattern SECRET_PAIR_PATTERN =
      Pattern.compile(
          "(?i)(\"?(?:authorization|cookie|set-cookie|password|passwd|secret|token|qr_?token|"
              + "api_?key|access_?token|refresh_?token|card_?number|cvv)\"?\\s*[:=]\\s*)"
              + "(\"[^\"]*\"|'[^']*'|[^\\s,;}\\]&]+)");

  @Override
  public String format(ILoggingEvent event) {
    Map<String, String> rawMdc = event.getMDCPropertyMap();
    Map<String, String> mdc = rawMdc == null ? Map.of() : rawMdc;
    String traceId = mdc.getOrDefault("traceId", "");
    String spanId = mdc.getOrDefault("spanId", "");
    String service = mdc.getOrDefault("service", "inventory-reservation-service");
    StringBuilder json = new StringBuilder(256);
    json.append('{');
    appendField(json, "timestamp", Instant.ofEpochMilli(event.getTimeStamp()).toString(), true);
    appendField(json, "level", event.getLevel().toString(), false);
    appendField(json, "service", redact(service), false);
    appendField(json, "logger", event.getLoggerName(), false);
    if (!traceId.isEmpty()) {
      appendField(json, "traceId", redact(traceId), false);
    }
    if (!spanId.isEmpty()) {
      appendField(json, "spanId", redact(spanId), false);
    }
    appendField(json, "message", redact(event.getFormattedMessage()), false);
    IThrowableProxy throwable = event.getThrowableProxy();
    if (throwable != null) {
      appendField(json, "errorType", throwable.getClassName(), false);
      appendField(json, "errorMessage", redact(throwable.getMessage()), false);
    }
    json.append('}').append('\n');
    return json.toString();
  }

  public static String redact(String raw) {
    if (raw == null || raw.isEmpty()) {
      return "";
    }
    String withoutBearer = BEARER_PATTERN.matcher(raw).replaceAll("Bearer " + REDACTED);
    return SECRET_PAIR_PATTERN.matcher(withoutBearer).replaceAll("$1" + REDACTED);
  }

  private static void appendField(StringBuilder out, String key, String value, boolean first) {
    if (!first) {
      out.append(',');
    }
    out.append('"').append(escapeJson(key)).append("\":\"").append(escapeJson(value)).append('"');
  }

  private static String escapeJson(String value) {
    if (value == null) {
      return "";
    }
    StringBuilder escaped = new StringBuilder(value.length());
    for (int i = 0; i < value.length(); i++) {
      char ch = value.charAt(i);
      switch (ch) {
        case '"' -> escaped.append("\\\"");
        case '\\' -> escaped.append("\\\\");
        case '\n' -> escaped.append("\\n");
        case '\r' -> escaped.append("\\r");
        case '\t' -> escaped.append("\\t");
        default -> {
          if (ch < 0x20) {
            escaped.append(String.format("\\u%04x", (int) ch));
          } else {
            escaped.append(ch);
          }
        }
      }
    }
    return escaped.toString();
  }
}
