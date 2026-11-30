package ticketing.admission.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;
import ticketing.admission.modules.waitingroom.application.commands.bindgrant.BindGrantHandler;
import ticketing.admission.modules.waitingroom.application.commands.freezecohort.FreezeCohortHandler;
import ticketing.admission.modules.waitingroom.application.commands.issuegrants.IssueGrantsHandler;
import ticketing.admission.modules.waitingroom.application.commands.joinqueue.JoinQueueHandler;
import ticketing.admission.modules.waitingroom.application.commands.openwaitingroom.OpenWaitingRoomHandler;
import ticketing.admission.modules.waitingroom.application.ports.outbound.AdmissionIdGenerator;
import ticketing.admission.modules.waitingroom.application.ports.outbound.CohortRankerPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.GrantEvidenceSignerPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.InventoryBindingGatewayPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomReadPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.application.queries.getmyqueuestatus.GetMyQueueStatusHandler;
import ticketing.admission.modules.waitingroom.application.queries.getpublicsnapshot.GetPublicSnapshotHandler;
import ticketing.admission.modules.waitingroom.domain.policies.AdaptiveCapacityPolicy;
import ticketing.admission.modules.waitingroom.infrastructure.crypto.EcdsaGrantEvidenceSigner;
import ticketing.admission.modules.waitingroom.infrastructure.crypto.HmacCohortRanker;
import ticketing.admission.modules.waitingroom.infrastructure.crypto.UuidAdmissionIdGenerator;
import ticketing.admission.modules.waitingroom.infrastructure.gateway.LocalInventoryBindingGateway;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.JpaWaitingRoomReadDao;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.JpaWaitingRoomRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionGrantRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataGrantBindingRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataQueueEntryRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataWaitingRoomRepository;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

@Configuration
public class AdmissionModuleConfiguration {
  @Bean
  Clock systemClock() {
    return Clock.systemUTC();
  }

  @Bean
  TransactionRunner transactionRunner(PlatformTransactionManager transactionManager) {
    return new SpringTransactionRunner(transactionManager);
  }

  @Bean
  RsaJwtVerifier rsaJwtVerifier(SecurityProperties props, ObjectMapper objectMapper) {
    return new RsaJwtVerifier(
        props.issuer(), props.audience(), props.publicKeyPem(), props.jwksUri(), objectMapper);
  }

  @Bean
  BearerTokenFilter bearerTokenFilter(RsaJwtVerifier jwtVerifier, Clock clock) {
    return new BearerTokenFilter(jwtVerifier, clock);
  }

  @Bean
  AdmissionIdGenerator admissionIdGenerator() {
    return new UuidAdmissionIdGenerator();
  }

  @Bean
  CohortRankerPort cohortRankerPort() {
    return new HmacCohortRanker();
  }

  @Bean
  GrantEvidenceSignerPort grantEvidenceSignerPort() {
    return new EcdsaGrantEvidenceSigner();
  }

  @Bean
  LocalInventoryBindingGateway localInventoryBindingGateway() {
    return new LocalInventoryBindingGateway();
  }

  @Bean
  AdaptiveCapacityPolicy adaptiveCapacityPolicy() {
    return new AdaptiveCapacityPolicy(10, 2, 200, 500, 15, 250, 5);
  }

  @Bean
  WaitingRoomRepository waitingRoomRepository(
      SpringDataWaitingRoomRepository roomRepository,
      SpringDataQueueEntryRepository entryRepository,
      SpringDataAdmissionGrantRepository grantRepository,
      SpringDataGrantBindingRepository bindingRepository) {
    return new JpaWaitingRoomRepository(
        roomRepository, entryRepository, grantRepository, bindingRepository);
  }

  @Bean
  WaitingRoomReadPort waitingRoomReadPort(
      SpringDataWaitingRoomRepository roomRepository,
      SpringDataQueueEntryRepository entryRepository,
      SpringDataAdmissionGrantRepository grantRepository,
      SpringDataGrantBindingRepository bindingRepository) {
    return new JpaWaitingRoomReadDao(
        roomRepository, entryRepository, grantRepository, bindingRepository);
  }

  @Bean
  OpenWaitingRoomHandler openWaitingRoomHandler(
      WaitingRoomRepository repository, TransactionRunner transactions, Clock clock) {
    return new OpenWaitingRoomHandler(repository, transactions, clock);
  }

  @Bean
  JoinQueueHandler joinQueueHandler(
      WaitingRoomRepository repository,
      AdmissionIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new JoinQueueHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  FreezeCohortHandler freezeCohortHandler(
      WaitingRoomRepository repository,
      CohortRankerPort ranker,
      TransactionRunner transactions,
      Clock clock) {
    return new FreezeCohortHandler(repository, ranker, transactions, clock);
  }

  @Bean
  IssueGrantsHandler issueGrantsHandler(
      WaitingRoomRepository repository,
      AdmissionIdGenerator idGenerator,
      AdaptiveCapacityPolicy capacityPolicy,
      TransactionRunner transactions,
      Clock clock) {
    return new IssueGrantsHandler(repository, idGenerator, capacityPolicy, transactions, clock);
  }

  @Bean
  BindGrantHandler bindGrantHandler(
      WaitingRoomRepository repository,
      AdmissionIdGenerator idGenerator,
      InventoryBindingGatewayPort inventoryGateway,
      GrantEvidenceSignerPort evidenceSigner,
      TransactionRunner transactions,
      Clock clock) {
    return new BindGrantHandler(
        repository, idGenerator, inventoryGateway, evidenceSigner, transactions, clock);
  }

  @Bean
  GetPublicSnapshotHandler getPublicSnapshotHandler(WaitingRoomReadPort readPort, Clock clock) {
    return new GetPublicSnapshotHandler(readPort, clock);
  }

  @Bean
  GetMyQueueStatusHandler getMyQueueStatusHandler(WaitingRoomReadPort readPort, Clock clock) {
    return new GetMyQueueStatusHandler(readPort, clock);
  }
}
