package ticketing.campaign.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.campaign.infra")
public record CampaignInfrastructureProperties(
    String sqsEndpoint,
    String awsRegion,
    String awsAccessKey,
    String awsSecretKey,
    String commandsQueueName,
    String repliesQueueName,
    String catalogRepliesQueueName,
    String kafkaBootstrapServers,
    String eventsTopic,
    String catalogGrpcHost,
    int catalogGrpcPort,
    String grpcBindAddress,
    int grpcPort,
    String grpcInternalAuthToken,
    boolean workersEnabled,
    Boolean kafkaRelayEnabled) {

  public String effectiveSqsEndpoint() {
    return sqsEndpoint != null && !sqsEndpoint.isBlank() ? sqsEndpoint.trim() : null;
  }

  public boolean effectiveKafkaRelayEnabled() {
    return kafkaRelayEnabled == null || kafkaRelayEnabled;
  }

  public String effectiveAwsRegion() {
    return awsRegion != null && !awsRegion.isBlank() ? awsRegion : "ap-southeast-1";
  }

  public String effectiveAwsAccessKey() {
    return awsAccessKey != null && !awsAccessKey.isBlank() ? awsAccessKey : "test";
  }

  public String effectiveAwsSecretKey() {
    return awsSecretKey != null && !awsSecretKey.isBlank() ? awsSecretKey : "test";
  }

  public String effectiveCommandsQueueName() {
    return commandsQueueName != null && !commandsQueueName.isBlank()
        ? commandsQueueName
        : "campaign-commands.fifo";
  }

  public String effectiveRepliesQueueName() {
    return repliesQueueName != null && !repliesQueueName.isBlank()
        ? repliesQueueName
        : "campaign-replies.fifo";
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
        : "ticketing.campaign.events.v1";
  }

  public String effectiveCatalogGrpcHost() {
    return catalogGrpcHost != null && !catalogGrpcHost.isBlank() ? catalogGrpcHost : "127.0.0.1";
  }

  public int effectiveCatalogGrpcPort() {
    return catalogGrpcPort > 0 ? catalogGrpcPort : 9183;
  }

  public String effectiveGrpcBindAddress() {
    return grpcBindAddress != null && !grpcBindAddress.isBlank()
        ? grpcBindAddress.trim()
        : "127.0.0.1";
  }

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9184;
  }

  public String effectiveGrpcInternalAuthToken() {
    return grpcInternalAuthToken == null ? "" : grpcInternalAuthToken.trim();
  }
}
