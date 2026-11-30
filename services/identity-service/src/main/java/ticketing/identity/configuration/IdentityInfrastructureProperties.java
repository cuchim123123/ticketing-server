package ticketing.identity.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.identity")
public record IdentityInfrastructureProperties(
    int grpcPort, String kafkaBootstrapServers, String eventsTopic, boolean workersEnabled) {

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9182;
  }
}
