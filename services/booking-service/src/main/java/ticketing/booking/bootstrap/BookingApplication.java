package ticketing.booking.bootstrap;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import ticketing.booking.configuration.BookingInfrastructureProperties;
import ticketing.booking.configuration.SecurityProperties;

@SpringBootApplication(
    scanBasePackages = "ticketing.booking",
    exclude = {KafkaAutoConfiguration.class})
@EntityScan(basePackages = "ticketing.booking")
@EnableJpaRepositories(basePackages = "ticketing.booking")
@EnableConfigurationProperties({SecurityProperties.class, BookingInfrastructureProperties.class})
public class BookingApplication {
  public static void main(String[] args) {
    SpringApplication.run(BookingApplication.class, args);
  }
}
