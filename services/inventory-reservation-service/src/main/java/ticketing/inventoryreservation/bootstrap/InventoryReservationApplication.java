package ticketing.inventoryreservation.bootstrap;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import ticketing.inventoryreservation.configuration.RuntimeProperties;

@SpringBootApplication(scanBasePackages = "ticketing.inventoryreservation")
@EnableConfigurationProperties(RuntimeProperties.class)
public class InventoryReservationApplication {
  public static void main(String[] args) {
    SpringApplication.run(InventoryReservationApplication.class, args);
  }
}
