package ticketing.catalog.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.catalog")
public record CatalogInfrastructureProperties(
    String grpcBindAddress,
    int grpcPort,
    String grpcInternalAuthToken,
    String awsRegion,
    String sqsEndpoint,
    String awsAccessKey,
    String awsSecretKey,
    String repliesQueueName,
    String kafkaBootstrapServers,
    String eventsTopic,
    boolean workersEnabled,
    Boolean kafkaRelayEnabled) {

  public String effectiveGrpcBindAddress() {
    return grpcBindAddress != null && !grpcBindAddress.isBlank()
        ? grpcBindAddress.trim()
        : "127.0.0.1";
  }

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9183;
  }

  public String effectiveGrpcInternalAuthToken() {
    return grpcInternalAuthToken == null ? "" : grpcInternalAuthToken.trim();
  }

  public boolean effectiveKafkaRelayEnabled() {
    return kafkaRelayEnabled == null || kafkaRelayEnabled;
  }
}
