package ticketing.identity.bootstrap;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import ticketing.identity.configuration.IdentityInfrastructureProperties;
import ticketing.identity.configuration.SecurityProperties;

@SpringBootApplication(
    scanBasePackages = "ticketing.identity",
    exclude = KafkaAutoConfiguration.class)
@EntityScan(basePackages = "ticketing.identity")
@EnableJpaRepositories(basePackages = "ticketing.identity")
@EnableConfigurationProperties({SecurityProperties.class, IdentityInfrastructureProperties.class})
public class IdentityApplication {
  public static void main(String[] args) {
    SpringApplication.run(IdentityApplication.class, args);
  }
}
