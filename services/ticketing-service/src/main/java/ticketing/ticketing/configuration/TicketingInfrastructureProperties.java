package ticketing.ticketing.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.ticketing.infra")
public record TicketingInfrastructureProperties(
    String sqsEndpoint,
    String awsRegion,
    String awsAccessKey,
    String awsSecretKey,
    String commandsQueueName,
    String catalogRepliesQueueName,
    String kafkaBootstrapServers,
    String eventsTopic,
    String grpcBindAddress,
    int grpcPort,
    String grpcInternalAuthToken,
    boolean workersEnabled,
    Boolean kafkaRelayEnabled) {

  public String effectiveSqsEndpoint() {
    return sqsEndpoint != null && !sqsEndpoint.isBlank() ? sqsEndpoint.trim() : "";
  }

  public String effectiveAwsRegion() {
    return awsRegion != null && !awsRegion.isBlank() ? awsRegion : "ap-southeast-1";
  }

  public String effectiveAwsAccessKey() {
    return awsAccessKey != null && !awsAccessKey.isBlank() ? awsAccessKey : "";
  }

  public String effectiveAwsSecretKey() {
    return awsSecretKey != null && !awsSecretKey.isBlank() ? awsSecretKey : "";
  }

  public String effectiveCommandsQueueName() {
    return commandsQueueName != null && !commandsQueueName.isBlank()
        ? commandsQueueName
        : "ticketing-commands.fifo";
  }

  public String effectiveCatalogRepliesQueueName() {
    return catalogRepliesQueueName != null && !catalogRepliesQueueName.isBlank()
        ? catalogRepliesQueueName
        : "catalog-replies.fifo";
  }

  public String effectiveKafkaBootstrapServers() {
    return kafkaBootstrapServers != null && !kafkaBootstrapServers.isBlank()
        ? kafkaBootstrapServers
        : "127.0.0.1:19092";
  }

  public String effectiveEventsTopic() {
    return eventsTopic != null && !eventsTopic.isBlank()
        ? eventsTopic
        : "ticketing.entitlement.events.v1";
  }

  public String effectiveGrpcBindAddress() {
    return grpcBindAddress != null && !grpcBindAddress.isBlank()
        ? grpcBindAddress.trim()
        : "127.0.0.1";
  }

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9188;
  }

  public String effectiveGrpcInternalAuthToken() {
    return grpcInternalAuthToken == null ? "" : grpcInternalAuthToken.trim();
  }

  public boolean effectiveKafkaRelayEnabled() {
    return kafkaRelayEnabled == null || kafkaRelayEnabled;
  }
}
