package ticketing.inventoryreservation.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.LoggingEvent;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import ticketing.inventoryreservation.configuration.RedactingJsonLogFormatter;
import ticketing.inventoryreservation.configuration.RuntimeProperties;

final class ConfigurationTest {

  @Test
  void acceptsBoundedRuntimeProperties() {
    var properties =
        new RuntimeProperties(
            "inventory-reservation-service",
            Duration.ofSeconds(20),
            Duration.ofSeconds(2),
            16,
            Duration.ofSeconds(2));
    assertEquals("inventory-reservation-service", properties.serviceName());
    assertEquals(16, properties.maxConcurrentProbes());
  }

  @Test
  void rejectsUnboundedOrNonPositiveRuntimeTimeouts() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new RuntimeProperties(
                "inventory-reservation-service",
                Duration.ZERO,
                Duration.ofSeconds(2),
                16,
                Duration.ofSeconds(2)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new RuntimeProperties(
                "inventory-reservation-service",
                Duration.ofSeconds(120),
                Duration.ofSeconds(2),
                16,
                Duration.ofSeconds(2)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new RuntimeProperties(
                "inventory-reservation-service",
                Duration.ofSeconds(20),
                Duration.ofSeconds(30),
                16,
                Duration.ofSeconds(2)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new RuntimeProperties(
                "inventory-reservation-service",
                Duration.ofSeconds(20),
                Duration.ofSeconds(2),
                16,
                Duration.ofSeconds(30)));
  }

  @Test
  void redactsSecretsAndPreservesTraceContextInStructuredJsonLogs() {
    var context = new LoggerContext();
    Logger logger = context.getLogger("ticketing.test");
    var event =
        new LoggingEvent(
            Logger.FQCN,
            logger,
            Level.ERROR,
            "Failed auth Authorization=Bearer TOPSECRET-JWT-999 Cookie=sid=COOKIE-888 "
                + "password=my-pass qrToken=QR-777",
            new IllegalStateException("apiKey=KEY-666"),
            null);
    event.setMDCPropertyMap(
        Map.of(
            "traceId", "4bf92f3577b34da6a3ce929d0e0e4736",
            "spanId", "00f067aa0ba902b7",
            "service", "inventory-reservation-service"));

    String formatted = new RedactingJsonLogFormatter().format(event);
    assertTrue(formatted.contains("\"traceId\":\"4bf92f3577b34da6a3ce929d0e0e4736\""));
    assertTrue(formatted.contains("\"spanId\":\"00f067aa0ba902b7\""));
    assertTrue(formatted.contains("[REDACTED]"));
    assertFalse(formatted.contains("TOPSECRET-JWT-999"));
    assertFalse(formatted.contains("COOKIE-888"));
    assertFalse(formatted.contains("my-pass"));
    assertFalse(formatted.contains("QR-777"));
    assertFalse(formatted.contains("KEY-666"));
  }
}
