package ticketing.payment.bootstrap;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@SpringBootApplication(
    scanBasePackages = "ticketing.payment",
    exclude = {KafkaAutoConfiguration.class})
@EntityScan(basePackages = "ticketing.payment")
@EnableJpaRepositories(basePackages = "ticketing.payment")
@ConfigurationPropertiesScan(basePackages = "ticketing.payment.configuration")
public class PaymentIntegrationApplication {
  public static void main(String[] args) {
    SpringApplication.run(PaymentIntegrationApplication.class, args);
  }
}
