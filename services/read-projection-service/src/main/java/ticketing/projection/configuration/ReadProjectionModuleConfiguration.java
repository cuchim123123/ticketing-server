package ticketing.projection.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.net.URI;
import java.time.Clock;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot.ApplyAvailabilitySnapshotHandler;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventHandler;
import ticketing.projection.modules.readmodel.application.commands.executeshadowrebuild.ExecuteShadowRebuildHandler;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.RealtimeBrokerPort;
import ticketing.projection.modules.readmodel.application.queries.getbookingstreamsnapshot.GetBookingStreamSnapshotHandler;
import ticketing.projection.modules.readmodel.application.queries.getofferavailability.GetOfferAvailabilityHandler;
import ticketing.projection.modules.readmodel.application.queries.getpubliccatalogsnapshot.GetPublicCatalogSnapshotHandler;
import ticketing.projection.modules.readmodel.domain.policies.OfferAvailabilityPolicy;
import ticketing.projection.modules.readmodel.infrastructure.kafka.ProjectionKafkaConsumerWorker;
import ticketing.projection.modules.readmodel.infrastructure.mongo.MongoGenerationProjectionStore;
import ticketing.projection.modules.readmodel.infrastructure.realtime.InProcessRealtimeBroker;
import ticketing.projection.modules.readmodel.infrastructure.realtime.RedisPubSubRealtimeBroker;
import ticketing.projection.modules.readmodel.infrastructure.storage.S3AndRedisPublicSnapshotStore;
import ticketing.projection.modules.readmodel.infrastructure.store.GenerationFencedPublicSnapshotStore;
import ticketing.projection.modules.readmodel.infrastructure.store.InMemoryGenerationProjectionStore;

@Configuration
public class ReadProjectionModuleConfiguration {
  @Bean
  Clock systemClock() {
    return Clock.systemUTC();
  }

  @Bean
  RsaJwtVerifier rsaJwtVerifier(SecurityProperties props, ObjectMapper objectMapper) {
    return new RsaJwtVerifier(
        props.issuer(), props.audience(), props.publicKeyPem(), props.jwksUri(), objectMapper);
  }

  // --- Production / Local Infrastructure Adapters (@Profile("!test")) ---

  @Bean(destroyMethod = "close")
  @Profile("!test")
  MongoClient projectionMongoClient(ProjectionInfrastructureProperties props) {
    return MongoClients.create(props.mongoUri());
  }

  @Bean
  @Profile("!test")
  ProjectionStorePort mongoProjectionStorePort(
      MongoClient mongoClient,
      ProjectionInfrastructureProperties props,
      ObjectMapper objectMapper) {
    return new MongoGenerationProjectionStore(mongoClient, props.mongoDatabase(), objectMapper);
  }

  @Bean(destroyMethod = "close")
  @Profile("!test")
  S3Client projectionS3Client(ProjectionInfrastructureProperties props) {
    S3ClientBuilder builder =
        S3Client.builder()
            .region(Region.of(props.effectiveAwsRegion()))
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build());
    if (!props.effectiveAwsAccessKey().isBlank() && !props.effectiveAwsSecretKey().isBlank()) {
      builder.credentialsProvider(
          StaticCredentialsProvider.create(
              AwsBasicCredentials.create(
                  props.effectiveAwsAccessKey(), props.effectiveAwsSecretKey())));
    }
    if (!props.effectiveS3Endpoint().isBlank()) {
      builder.endpointOverride(URI.create(props.effectiveS3Endpoint()));
    }
    return builder.build();
  }

  @Bean
  @Profile("!test")
  PublicSnapshotStorePort s3AndRedisPublicSnapshotStore(
      S3Client s3Client, ProjectionInfrastructureProperties props, ObjectMapper objectMapper) {
    return new S3AndRedisPublicSnapshotStore(
        s3Client,
        props.snapshotBucket(),
        props.redisHost(),
        props.effectiveRedisPort(),
        props.redisUsername(),
        props.redisPassword(),
        objectMapper);
  }

  @Bean
  @Profile("!test")
  RealtimeBrokerPort redisPubSubRealtimeBroker(
      ProjectionInfrastructureProperties props, ObjectMapper objectMapper) {
    return new RedisPubSubRealtimeBroker(
        props.redisHost(),
        props.effectiveRedisPort(),
        props.redisUsername(),
        props.redisPassword(),
        objectMapper);
  }

  @Bean
  @Profile("!test")
  ProjectionKafkaConsumerWorker projectionKafkaConsumerWorker(
      ProjectionInfrastructureProperties props,
      ApplyCatalogEventHandler catalogHandler,
      ApplyCampaignEventHandler campaignHandler,
      ApplyAvailabilitySnapshotHandler availabilityHandler,
      ApplyBookingEventHandler bookingHandler,
      ObjectMapper objectMapper) {
    return new ProjectionKafkaConsumerWorker(
        props.workersEnabled(),
        props.kafkaBootstrapServers(),
        props.kafkaGroupId(),
        catalogHandler,
        campaignHandler,
        availabilityHandler,
        bookingHandler,
        objectMapper);
  }

  // --- Isolated Test-Only Adapters (STRICTLY @Profile("test")) ---

  @Bean
  @Profile("test")
  ProjectionStorePort testInMemoryProjectionStore() {
    return new InMemoryGenerationProjectionStore();
  }

  @Bean
  @Profile("test")
  PublicSnapshotStorePort testInMemoryPublicSnapshotStore() {
    return new GenerationFencedPublicSnapshotStore();
  }

  @Bean
  @Profile("test")
  RealtimeBrokerPort testInProcessRealtimeBroker() {
    return new InProcessRealtimeBroker();
  }

  // --- Application Use Case Handlers ---

  @Bean
  OfferAvailabilityPolicy offerAvailabilityPolicy() {
    return new OfferAvailabilityPolicy();
  }

  @Bean
  ApplyCatalogEventHandler applyCatalogEventHandler(ProjectionStorePort store, Clock clock) {
    return new ApplyCatalogEventHandler(store, clock);
  }

  @Bean
  ApplyCampaignEventHandler applyCampaignEventHandler(
      ProjectionStorePort store, PublicSnapshotStorePort snapshotStore, Clock clock) {
    return new ApplyCampaignEventHandler(store, snapshotStore, clock);
  }

  @Bean
  ApplyAvailabilitySnapshotHandler applyAvailabilitySnapshotHandler(
      ProjectionStorePort store,
      PublicSnapshotStorePort snapshotStore,
      OfferAvailabilityPolicy policy,
      Clock clock) {
    return new ApplyAvailabilitySnapshotHandler(store, snapshotStore, policy, clock);
  }

  @Bean
  ApplyBookingEventHandler applyBookingEventHandler(
      ProjectionStorePort store, RealtimeBrokerPort broker, Clock clock) {
    return new ApplyBookingEventHandler(store, broker, clock);
  }

  @Bean
  ExecuteShadowRebuildHandler executeShadowRebuildHandler(
      ProjectionStorePort store, PublicSnapshotStorePort snapshotStore, Clock clock) {
    return new ExecuteShadowRebuildHandler(store, snapshotStore, clock);
  }

  @Bean
  GetPublicCatalogSnapshotHandler getPublicCatalogSnapshotHandler(
      ProjectionStorePort store, PublicSnapshotStorePort snapshotStore) {
    return new GetPublicCatalogSnapshotHandler(store, snapshotStore);
  }

  @Bean
  GetOfferAvailabilityHandler getOfferAvailabilityHandler(ProjectionStorePort store) {
    return new GetOfferAvailabilityHandler(store);
  }

  @Bean
  GetBookingStreamSnapshotHandler getBookingStreamSnapshotHandler(ProjectionStorePort store) {
    return new GetBookingStreamSnapshotHandler(store);
  }

  @Bean
  ProjectionAuthAndSseFilter projectionAuthAndSseFilterBean(
      RsaJwtVerifier jwtVerifier,
      GetBookingStreamSnapshotHandler streamSnapshotHandler,
      RealtimeBrokerPort realtimeBroker,
      ProjectionInfrastructureProperties props,
      ObjectMapper objectMapper,
      Clock clock,
      MeterRegistry meterRegistry) {
    ProjectionAuthAndSseFilter filter =
        new ProjectionAuthAndSseFilter(
            jwtVerifier,
            streamSnapshotHandler,
            realtimeBroker,
            objectMapper,
            clock,
            props.effectiveSseMaxConnections(),
            props.effectiveSseHeartbeatIntervalMs(),
            props.effectiveSseSessionTimeoutMs(),
            props.effectiveSseQueueCapacity());
    Gauge.builder(
            "ticketing_projection_sse_active_streams",
            filter,
            ProjectionAuthAndSseFilter::activeConnectionCount)
        .register(meterRegistry);
    Counter.builder("ticketing_projection_privacy_purge_failures").register(meterRegistry);
    Timer.builder("ticketing_projection_lag").publishPercentileHistogram().register(meterRegistry);
    return filter;
  }

  @Bean
  FilterRegistrationBean<ProjectionAuthAndSseFilter> projectionAuthAndSseFilter(
      ProjectionAuthAndSseFilter filter) {
    FilterRegistrationBean<ProjectionAuthAndSseFilter> reg = new FilterRegistrationBean<>();
    reg.setFilter(filter);
    reg.addUrlPatterns("/*");
    reg.setAsyncSupported(true);
    reg.setOrder(1);
    return reg;
  }
}
