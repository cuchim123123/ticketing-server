package ticketing.campaign.bootstrap;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@SpringBootApplication(
    scanBasePackages = "ticketing.campaign",
    exclude = {KafkaAutoConfiguration.class})
@EntityScan(basePackages = "ticketing.campaign")
@EnableJpaRepositories(basePackages = "ticketing.campaign")
@ConfigurationPropertiesScan(basePackages = "ticketing.campaign.configuration")
public class SalesCampaignApplication {
  public static void main(String[] args) {
    SpringApplication.run(SalesCampaignApplication.class, args);
  }
}
