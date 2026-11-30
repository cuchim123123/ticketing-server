package ticketing.inventoryreservation.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.inventory")
public record InventoryInfrastructureProperties(
    String instanceId,
    int leaseSeconds,
    String redisClusterNodes,
    String redisUsername,
    String redisPassword,
    String redisHostOverride,
    String awsRegion,
    String sqsEndpoint,
    String dynamodbEndpoint,
    String awsAccessKey,
    String awsSecretKey,
    String persistenceQueueName,
    String commandsQueueName,
    String bookingCommandsQueueName,
    String catalogRepliesQueueName,
    String campaignRepliesQueueName,
    String kafkaBootstrapServers,
    String eventsTopic,
    int grpcPort,
    boolean workersEnabled) {

  public String effectiveInstanceId() {
    return (instanceId == null || instanceId.isBlank()) ? "inventory-node-1" : instanceId;
  }

  public int effectiveLeaseSeconds() {
    return leaseSeconds > 0 ? leaseSeconds : 300;
  }

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9181;
  }
}
