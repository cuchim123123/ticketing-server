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
    boolean workersEnabled) {

  public int effectiveRedisPort() {
    return redisPort > 0 ? redisPort : 6390;
  }
}
