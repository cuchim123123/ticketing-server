package ticketing.ticketing.bootstrap;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import ticketing.ticketing.configuration.SecurityProperties;
import ticketing.ticketing.configuration.TicketingInfrastructureProperties;
import ticketing.ticketing.configuration.TicketingSigningProperties;

@SpringBootApplication(
    scanBasePackages = "ticketing.ticketing",
    exclude = {KafkaAutoConfiguration.class})
@EntityScan(basePackages = "ticketing.ticketing")
@EnableJpaRepositories(basePackages = "ticketing.ticketing")
@EnableConfigurationProperties({
  SecurityProperties.class,
  TicketingInfrastructureProperties.class,
  TicketingSigningProperties.class
})
public class TicketingApplication {
  public static void main(String[] args) {
    SpringApplication.run(TicketingApplication.class, args);
  }
}
