package ticketing.catalog.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.catalog")
public record CatalogInfrastructureProperties(
    int grpcPort,
    String awsRegion,
    String sqsEndpoint,
    String awsAccessKey,
    String awsSecretKey,
    String repliesQueueName,
    String kafkaBootstrapServers,
    String eventsTopic,
    boolean workersEnabled,
    Boolean kafkaRelayEnabled) {

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9183;
  }

  public boolean effectiveKafkaRelayEnabled() {
    return kafkaRelayEnabled == null || kafkaRelayEnabled;
  }
}
