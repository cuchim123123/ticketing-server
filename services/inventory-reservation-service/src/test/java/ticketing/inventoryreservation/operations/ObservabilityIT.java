package ticketing.inventoryreservation.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import ticketing.inventoryreservation.bootstrap.InventoryReservationApplication;

@ActiveProfiles("test")
@AutoConfigureObservability
@ExtendWith(OutputCaptureExtension.class)
@SpringBootTest(
    classes = {
      InventoryReservationApplication.class,
      InventoryTestConfiguration.class,
      ObservabilityIT.TestProbeConfig.class
    },
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "management.server.port=0",
      "management.tracing.sampling.probability=1.0",
      "management.otlp.tracing.export.enabled=false"
    })
final class ObservabilityIT {

  @LocalServerPort private int serverPort;
  @LocalManagementPort private int managementPort;

  @Test
  void propagatesW3cTraceAndRedactsSensitiveSentinelsFromStructuredLogs(CapturedOutput output)
      throws Exception {
    String traceId = "4bf92f3577b34da6a3ce929d0e0e4736";
    HttpClient client = HttpClient.newHttpClient();
    HttpRequest request =
        HttpRequest.newBuilder()
            .uri(URI.create("http://127.0.0.1:" + serverPort + "/test-only/probe"))
            .header("traceparent", "00-" + traceId + "-00f067aa0ba902b7-01")
            .header("Authorization", "Bearer SENTINEL-BEARER-TOKEN-12345")
            .header("Cookie", "session=SENTINEL-COOKIE-67890")
            .GET()
            .build();

    HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
    assertEquals(200, response.statusCode());

    String logs = output.getAll();
    assertTrue(logs.contains(traceId), "Expected W3C traceId in structured logs: " + logs);
    assertFalse(logs.contains("SENTINEL-BEARER-TOKEN-12345"));
    assertFalse(logs.contains("SENTINEL-COOKIE-67890"));
    assertTrue(logs.contains("[REDACTED]"));

    HttpResponse<String> liveness =
        client.send(
            HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + managementPort + "/actuator/health/liveness"))
                .GET()
                .build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, liveness.statusCode());
  }

  @TestConfiguration
  static class TestProbeConfig {
    @Bean
    TestProbeEndpoint testProbeEndpoint() {
      return new TestProbeEndpoint();
    }
  }

  @RestController
  static class TestProbeEndpoint {
    @GetMapping("/test-only/probe")
    String probe(
        @RequestHeader(value = "Authorization", required = false) String auth,
        @RequestHeader(value = "Cookie", required = false) String cookie) {
      LoggerFactory.getLogger(TestProbeEndpoint.class)
          .info("Test probe invoked Authorization={} Cookie={}", auth, cookie);
      return "ok";
    }
  }
}
