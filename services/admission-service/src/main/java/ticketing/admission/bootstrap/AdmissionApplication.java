package ticketing.admission.bootstrap;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@SpringBootApplication(
    scanBasePackages = "ticketing.admission",
    exclude = KafkaAutoConfiguration.class)
@EntityScan(basePackages = "ticketing.admission")
@EnableJpaRepositories(basePackages = "ticketing.admission")
@ConfigurationPropertiesScan(basePackages = "ticketing.admission.configuration")
public class AdmissionApplication {
  public static void main(String[] args) {
    SpringApplication.run(AdmissionApplication.class, args);
  }
}
