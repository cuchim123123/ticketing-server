package ticketing.projection.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.projection")
public record ProjectionInfrastructureProperties(
    String mongoUri,
    String mongoDatabase,
    String redisHost,
    int redisPort,
    String redisUsername,
    String redisPassword,
    String awsRegion,
    String s3Endpoint,
    String awsAccessKey,
    String awsSecretKey,
    String snapshotBucket,
    String kafkaBootstrapServers,
    String kafkaGroupId,
    boolean workersEnabled,
    int sseMaxConnections,
    long sseHeartbeatIntervalMs,
    long sseSessionTimeoutMs,
    int sseQueueCapacity) {

  public int effectiveRedisPort() {
    return redisPort > 0 ? redisPort : 6390;
  }

  public String effectiveAwsRegion() {
    return awsRegion != null && !awsRegion.isBlank() ? awsRegion : "ap-southeast-1";
  }

  public String effectiveS3Endpoint() {
    return s3Endpoint != null && !s3Endpoint.isBlank() ? s3Endpoint.trim() : "";
  }

  public String effectiveAwsAccessKey() {
    return awsAccessKey != null && !awsAccessKey.isBlank() ? awsAccessKey : "";
  }

  public String effectiveAwsSecretKey() {
    return awsSecretKey != null && !awsSecretKey.isBlank() ? awsSecretKey : "";
  }

  public int effectiveSseMaxConnections() {
    return sseMaxConnections > 0 ? sseMaxConnections : 2000;
  }

  public long effectiveSseHeartbeatIntervalMs() {
    return sseHeartbeatIntervalMs > 0 ? sseHeartbeatIntervalMs : 15_000L;
  }

  public long effectiveSseSessionTimeoutMs() {
    return sseSessionTimeoutMs > 0 ? sseSessionTimeoutMs : 300_000L;
  }

  public int effectiveSseQueueCapacity() {
    return sseQueueCapacity > 0 ? sseQueueCapacity : 128;
  }
}
