package ticketing.ticketing.bootstrap;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import ticketing.ticketing.configuration.SecurityProperties;

@SpringBootApplication(scanBasePackages = "ticketing.ticketing")
@EntityScan(basePackages = "ticketing.ticketing")
@EnableJpaRepositories(basePackages = "ticketing.ticketing")
@EnableConfigurationProperties({SecurityProperties.class})
public class TicketingApplication {
  public static void main(String[] args) {
    SpringApplication.run(TicketingApplication.class, args);
  }
}
