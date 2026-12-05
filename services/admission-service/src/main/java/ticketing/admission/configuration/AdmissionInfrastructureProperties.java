package ticketing.admission.configuration;

import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.admission")
public record AdmissionInfrastructureProperties(
    String redisHost,
    int redisPort,
    String redisUsername,
    String redisPassword,
    String inventoryGrpcHost,
    int inventoryGrpcPort,
    String grpcBindAddress,
    int grpcPort,
    String grpcInternalAuthToken,
    String awsRegion,
    String sqsEndpoint,
    String awsAccessKey,
    String awsSecretKey,
    String commandsQueueName,
    String catalogRepliesQueueName,
    String campaignRepliesQueueName,
    String kafkaBootstrapServers,
    String eventsTopic,
    boolean workersEnabled,
    Boolean kafkaRelayEnabled,
    String instanceId,
    String signingKeyId,
    String signingPrivateKeyPem,
    String signingPublicKeyPem,
    Map<String, String> verificationPublicKeysPem,
    boolean allowEphemeralSigningKey) {

  public AdmissionInfrastructureProperties {
    verificationPublicKeysPem =
        verificationPublicKeysPem == null ? Map.of() : Map.copyOf(verificationPublicKeysPem);
  }

  public int effectiveRedisPort() {
    return redisPort > 0 ? redisPort : 6389;
  }

  public int effectiveInventoryGrpcPort() {
    return inventoryGrpcPort > 0 ? inventoryGrpcPort : 9181;
  }

  public String effectiveGrpcBindAddress() {
    return grpcBindAddress != null && !grpcBindAddress.isBlank()
        ? grpcBindAddress.trim()
        : "127.0.0.1";
  }

  public int effectiveGrpcPort() {
    return grpcPort > 0 ? grpcPort : 9186;
  }

  public String effectiveGrpcInternalAuthToken() {
    return grpcInternalAuthToken == null ? "" : grpcInternalAuthToken.trim();
  }

  public boolean effectiveKafkaRelayEnabled() {
    return kafkaRelayEnabled == null || kafkaRelayEnabled;
  }

  public String effectiveAwsRegion() {
    return awsRegion != null && !awsRegion.isBlank() ? awsRegion.trim() : "ap-southeast-1";
  }

  public Map<String, String> effectiveVerificationPublicKeysPem() {
    return verificationPublicKeysPem == null ? Map.of() : Map.copyOf(verificationPublicKeysPem);
  }
}
