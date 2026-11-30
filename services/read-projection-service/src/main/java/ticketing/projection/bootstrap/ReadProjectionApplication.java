package ticketing.projection.bootstrap;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import ticketing.projection.configuration.SecurityProperties;

@SpringBootApplication(scanBasePackages = "ticketing.projection")
@EnableConfigurationProperties({SecurityProperties.class})
public class ReadProjectionApplication {
  public static void main(String[] args) {
    SpringApplication.run(ReadProjectionApplication.class, args);
  }
}
