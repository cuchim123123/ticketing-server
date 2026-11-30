package ticketing.admission.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.admission")
public record AdmissionInfrastructureProperties(
    String redisHost,
    int redisPort,
    String redisUsername,
    String redisPassword,
    String inventoryGrpcHost,
    int inventoryGrpcPort,
    int grpcPort,
    String awsRegion,
    String sqsEndpoint,
    String awsAccessKey,
    String awsSecretKey,
    String commandsQueueName,
    String catalogRepliesQueueName,
    String campaignRepliesQueueName,
    String kafkaBootstrapServers,
    String eventsTopic,
    boolean workersEnabled) {

  public int effectiveRedisPort() {
    return redisPort > 0 ? redisPort : 6389;
  }

  public int effectiveInventoryGrpcPort() {
    return inventoryGrpcPort > 0 ? inventoryGrpcPort : 9181;
  }

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9186;
  }
}
