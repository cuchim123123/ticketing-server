package ticketing.admission.operations;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomReadPort;
import ticketing.admission.modules.waitingroom.infrastructure.gateway.LocalInventoryBindingGateway;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.JpaWaitingRoomReadDao;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionGrantRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataGrantBindingRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataQueueEntryRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataWaitingRoomRepository;

/** Test-only adapter wiring isolated strictly in {@code src/test}. */
@TestConfiguration
public class AdmissionTestConfiguration {
  @Bean
  LocalInventoryBindingGateway localInventoryBindingGateway() {
    return new LocalInventoryBindingGateway();
  }

  @Bean
  WaitingRoomReadPort testJpaWaitingRoomReadPort(
      SpringDataWaitingRoomRepository roomRepository,
      SpringDataQueueEntryRepository entryRepository,
      SpringDataAdmissionGrantRepository grantRepository,
      SpringDataGrantBindingRepository bindingRepository) {
    return new JpaWaitingRoomReadDao(
        roomRepository, entryRepository, grantRepository, bindingRepository);
  }
}
