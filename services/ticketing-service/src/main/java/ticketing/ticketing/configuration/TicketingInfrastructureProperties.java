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
    int grpcPort,
    boolean workersEnabled) {

  public String effectiveSqsEndpoint() {
    return sqsEndpoint != null && !sqsEndpoint.isBlank() ? sqsEndpoint : "http://127.0.0.1:4566";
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
        : "ticketing.ticketing.events.v1";
  }

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9188;
  }
}
