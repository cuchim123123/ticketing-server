package ticketing.paymentegress.bootstrap;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication(scanBasePackages = "ticketing.paymentegress")
@ConfigurationPropertiesScan(basePackages = "ticketing.paymentegress.configuration")
public class PaymentEgressGatewayApplication {
  public static void main(String[] args) {
    SpringApplication.run(PaymentEgressGatewayApplication.class, args);
  }
}
