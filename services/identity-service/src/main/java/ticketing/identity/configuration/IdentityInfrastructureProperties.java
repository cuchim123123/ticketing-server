package ticketing.identity.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.identity")
public record IdentityInfrastructureProperties(
    int grpcPort,
    String kafkaBootstrapServers,
    String eventsTopic,
    boolean workersEnabled,
    Boolean kafkaRelayEnabled) {

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9182;
  }

  public boolean effectiveKafkaRelayEnabled() {
    return kafkaRelayEnabled == null || kafkaRelayEnabled;
  }
}
