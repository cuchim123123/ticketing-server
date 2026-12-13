package ticketing.inventoryreservation.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.inventory")
public record InventoryInfrastructureProperties(
    String instanceId,
    String advertisedUrl,
    int leaseSeconds,
    int maxJournalLagPerLane,
    String redisClusterNodes,
    String redisUsername,
    String redisPassword,
    String redisHostOverride,
    String awsRegion,
    String sqsEndpoint,
    String dynamodbEndpoint,
    String s3Endpoint,
    String snapshotBucket,
    String awsAccessKey,
    String awsSecretKey,
    String persistenceQueueName,
    String commandsQueueName,
    String recoveryQueueName,
    String bookingCommandsQueueName,
    String catalogRepliesQueueName,
    String campaignRepliesQueueName,
    String kafkaBootstrapServers,
    String eventsTopic,
    String grpcBindAddress,
    int grpcPort,
    String grpcInternalAuthToken,
    boolean workersEnabled) {

  public String effectiveInstanceId(String processIncarnationToken) {
    String prefix =
        (instanceId == null || instanceId.isBlank()) ? "inventory-node" : instanceId.trim();
    return prefix + "-" + processIncarnationToken;
  }

  public String effectiveAdvertisedUrl() {
    return advertisedUrl == null ? "" : advertisedUrl.trim();
  }

  public int effectiveLeaseSeconds() {
    return leaseSeconds > 0 ? leaseSeconds : 60;
  }

  public int effectiveMaxJournalLagPerLane() {
    return maxJournalLagPerLane > 0 ? maxJournalLagPerLane : 512;
  }

  public String effectiveRecoveryQueueName() {
    return (recoveryQueueName == null || recoveryQueueName.isBlank())
        ? "inventory-recovery.fifo"
        : recoveryQueueName.trim();
  }

  public String effectiveGrpcBindAddress() {
    return grpcBindAddress != null && !grpcBindAddress.isBlank()
        ? grpcBindAddress.trim()
        : "127.0.0.1";
  }

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9181;
  }

  public String effectiveGrpcInternalAuthToken() {
    return grpcInternalAuthToken == null ? "" : grpcInternalAuthToken.trim();
  }

  public String effectiveSnapshotBucket() {
    return (snapshotBucket == null || snapshotBucket.isBlank())
        ? "ticketing-inventory-snapshots"
        : snapshotBucket.trim();
  }
}
