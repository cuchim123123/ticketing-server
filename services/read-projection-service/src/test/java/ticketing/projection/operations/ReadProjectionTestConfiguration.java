package ticketing.projection.operations;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.RealtimeBrokerPort;
import ticketing.projection.modules.readmodel.infrastructure.realtime.InProcessRealtimeBroker;
import ticketing.projection.modules.readmodel.infrastructure.store.GenerationFencedPublicSnapshotStore;
import ticketing.projection.modules.readmodel.infrastructure.store.InMemoryGenerationProjectionStore;

/** Test-only in-memory adapter wiring isolated strictly in {@code src/test}. */
@TestConfiguration
public class ReadProjectionTestConfiguration {
  @Bean
  ProjectionStorePort testInMemoryProjectionStore() {
    return new InMemoryGenerationProjectionStore();
  }

  @Bean
  PublicSnapshotStorePort testInMemoryPublicSnapshotStore() {
    return new GenerationFencedPublicSnapshotStore();
  }

  @Bean
  RealtimeBrokerPort testInProcessRealtimeBroker() {
    return new InProcessRealtimeBroker();
  }
}
