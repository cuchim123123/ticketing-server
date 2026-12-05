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

  /**
   * Produces a process-unique incarnation identity so multiple instances or restarts never share a
   * static owner ID.
   */
  public String effectiveInstanceId(String processIncarnationToken) {
    String prefix =
        (instanceId == null || instanceId.isBlank()) ? "inventory-node" : instanceId.trim();
    return prefix + "-" + processIncarnationToken;
  }

  public int effectiveLeaseSeconds() {
    return leaseSeconds > 0 ? leaseSeconds : 60;
  }

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9181;
  }
}
