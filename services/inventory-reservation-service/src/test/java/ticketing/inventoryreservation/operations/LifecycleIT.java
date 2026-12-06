package ticketing.inventoryreservation.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.ActiveProfiles;
import ticketing.inventoryreservation.bootstrap.InventoryReservationApplication;

@ActiveProfiles("test")
@AutoConfigureObservability
@SpringBootTest(
    classes = {InventoryReservationApplication.class, InventoryTestConfiguration.class},
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {"management.server.port=0", "management.otlp.tracing.export.enabled=false"})
final class LifecycleIT {

  @LocalServerPort private int serverPort;
  @LocalManagementPort private int managementPort;
  @Autowired private TestRestTemplate restTemplate;

  @Test
  void bootsStandaloneWithDatastoresOfflineAndExposesOnlyApprovedManagementEndpoints() {
    assertTrue(serverPort > 0);
    assertTrue(managementPort > 0);
    String mgmtBase = "http://127.0.0.1:" + managementPort;

    var liveness = restTemplate.getForEntity(mgmtBase + "/actuator/health/liveness", String.class);
    assertEquals(HttpStatus.OK, liveness.getStatusCode());
    assertNotNull(liveness.getBody());
    assertTrue(liveness.getBody().contains("\"status\":\"UP\""));
    assertFalse(liveness.getBody().contains("components"));

    var readiness =
        restTemplate.getForEntity(mgmtBase + "/actuator/health/readiness", String.class);
    assertEquals(HttpStatus.OK, readiness.getStatusCode());
    assertNotNull(readiness.getBody());
    assertTrue(readiness.getBody().contains("\"status\":\"UP\""));
    assertFalse(readiness.getBody().contains("components"));

    var prometheus = restTemplate.getForEntity(mgmtBase + "/actuator/prometheus", String.class);
    assertEquals(HttpStatus.OK, prometheus.getStatusCode());
    assertNotNull(prometheus.getBody());
    assertTrue(prometheus.getBody().contains("service=\"inventory-reservation-service\""));

    assertEquals(
        HttpStatus.NOT_FOUND,
        restTemplate.getForEntity(mgmtBase + "/actuator/env", String.class).getStatusCode());
    assertEquals(
        HttpStatus.NOT_FOUND,
        restTemplate.getForEntity(mgmtBase + "/actuator/beans", String.class).getStatusCode());
    assertEquals(
        HttpStatus.NOT_FOUND,
        restTemplate
            .getForEntity(mgmtBase + "/actuator/configprops", String.class)
            .getStatusCode());
  }
}
