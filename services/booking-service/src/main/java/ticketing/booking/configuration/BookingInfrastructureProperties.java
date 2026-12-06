package ticketing.booking.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.booking.infra")
public record BookingInfrastructureProperties(
    String sqsEndpoint,
    String awsRegion,
    String awsAccessKey,
    String awsSecretKey,
    String commandsQueueName,
    String repliesQueueName,
    String kafkaBootstrapServers,
    String eventsTopic,
    String grpcBindAddress,
    int grpcPort,
    String grpcInternalAuthToken,
    boolean workersEnabled,
    Boolean kafkaRelayEnabled,
    String instanceId,
    String catalogBaseUrl) {

  public String effectiveSqsEndpoint() {
    return sqsEndpoint != null && !sqsEndpoint.isBlank() ? sqsEndpoint.trim() : null;
  }

  public String effectiveAwsRegion() {
    return awsRegion != null && !awsRegion.isBlank() ? awsRegion.trim() : "ap-southeast-1";
  }

  public String effectiveCommandsQueueName() {
    return commandsQueueName != null && !commandsQueueName.isBlank()
        ? commandsQueueName.trim()
        : "booking-commands.fifo";
  }

  public String effectiveRepliesQueueName() {
    return repliesQueueName != null && !repliesQueueName.isBlank()
        ? repliesQueueName.trim()
        : "booking-replies.fifo";
  }

  public String effectiveKafkaBootstrapServers() {
    return kafkaBootstrapServers != null && !kafkaBootstrapServers.isBlank()
        ? kafkaBootstrapServers.trim()
        : "127.0.0.1:19092";
  }

  public String effectiveEventsTopic() {
    return eventsTopic != null && !eventsTopic.isBlank()
        ? eventsTopic.trim()
        : "ticketing.booking.events.v1";
  }

  public String effectiveGrpcBindAddress() {
    return grpcBindAddress != null && !grpcBindAddress.isBlank()
        ? grpcBindAddress.trim()
        : "127.0.0.1";
  }

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9187;
  }

  public String effectiveGrpcInternalAuthToken() {
    return grpcInternalAuthToken == null ? "" : grpcInternalAuthToken.trim();
  }

  public boolean effectiveKafkaRelayEnabled() {
    return kafkaRelayEnabled == null || kafkaRelayEnabled;
  }

  public String effectiveCatalogBaseUrl() {
    return catalogBaseUrl != null && !catalogBaseUrl.isBlank()
        ? catalogBaseUrl.trim().replaceAll("/+$", "")
        : "http://127.0.0.1:8083";
  }
}
