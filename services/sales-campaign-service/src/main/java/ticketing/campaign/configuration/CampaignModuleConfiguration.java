package ticketing.campaign.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;
import ticketing.campaign.modules.campaign.application.commands.activatecampaign.ActivateCampaignHandler;
import ticketing.campaign.modules.campaign.application.commands.adjustofferallocation.AdjustOfferAllocationHandler;
import ticketing.campaign.modules.campaign.application.commands.amendcampaigndraft.AmendCampaignDraftHandler;
import ticketing.campaign.modules.campaign.application.commands.amendcampaignofferdraft.AmendCampaignOfferDraftHandler;
import ticketing.campaign.modules.campaign.application.commands.closecampaign.CloseCampaignHandler;
import ticketing.campaign.modules.campaign.application.commands.completecampaignactivation.CompleteCampaignActivationHandler;
import ticketing.campaign.modules.campaign.application.commands.configurecampaignoffer.ConfigureCampaignOfferHandler;
import ticketing.campaign.modules.campaign.application.commands.createcampaign.CreateCampaignHandler;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignIdGenerator;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignLifecyclePort;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignReadPort;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.application.queries.getcampaign.GetCampaignHandler;
import ticketing.campaign.modules.campaign.application.queries.listcampaignoffers.ListCampaignOffersHandler;
import ticketing.campaign.modules.campaign.application.queries.listeventcampaigns.ListEventCampaignsHandler;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignUuidGenerator;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.JpaCampaignLifecycleAdapter;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.JpaCampaignReadDao;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.JpaSalesCampaignRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignBarrierRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOfferRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOutboxRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignRevisionRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataSalesCampaignRepository;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

@Configuration
public class CampaignModuleConfiguration {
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
  SalesCampaignRepository salesCampaignRepository(
      SpringDataSalesCampaignRepository campaignRepository,
      SpringDataCampaignOfferRepository offerRepository,
      SpringDataCampaignRevisionRepository revisionRepository,
      ObjectMapper objectMapper) {
    return new JpaSalesCampaignRepository(
        campaignRepository, offerRepository, revisionRepository, objectMapper);
  }

  @Bean
  CampaignReadPort campaignReadPort(
      SpringDataSalesCampaignRepository campaignRepository,
      SpringDataCampaignOfferRepository offerRepository) {
    return new JpaCampaignReadDao(campaignRepository, offerRepository);
  }

  @Bean
  CampaignIdGenerator campaignIdGenerator() {
    return new CampaignUuidGenerator();
  }

  @Bean
  CreateCampaignHandler createCampaignHandler(
      SalesCampaignRepository repository,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new CreateCampaignHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  AmendCampaignDraftHandler amendCampaignDraftHandler(
      SalesCampaignRepository repository, TransactionRunner transactions, Clock clock) {
    return new AmendCampaignDraftHandler(repository, transactions, clock);
  }

  @Bean
  ConfigureCampaignOfferHandler configureCampaignOfferHandler(
      SalesCampaignRepository repository,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new ConfigureCampaignOfferHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  AmendCampaignOfferDraftHandler amendCampaignOfferDraftHandler(
      SalesCampaignRepository repository, TransactionRunner transactions, Clock clock) {
    return new AmendCampaignOfferDraftHandler(repository, transactions, clock);
  }

  @Bean
  GetCampaignHandler getCampaignHandler(CampaignReadPort readPort) {
    return new GetCampaignHandler(readPort);
  }

  @Bean
  ListEventCampaignsHandler listEventCampaignsHandler(CampaignReadPort readPort) {
    return new ListEventCampaignsHandler(readPort);
  }

  @Bean
  ListCampaignOffersHandler listCampaignOffersHandler(CampaignReadPort readPort) {
    return new ListCampaignOffersHandler(readPort);
  }

  @Bean
  CampaignLifecyclePort campaignLifecyclePort(
      SpringDataCampaignOutboxRepository outboxRepository,
      SpringDataCampaignInboxRepository inboxRepository,
      SpringDataCampaignBarrierRepository barrierRepository) {
    return new JpaCampaignLifecycleAdapter(outboxRepository, inboxRepository, barrierRepository);
  }

  @Bean
  ActivateCampaignHandler activateCampaignHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new ActivateCampaignHandler(repository, lifecyclePort, idGenerator, transactions, clock);
  }

  @Bean
  CompleteCampaignActivationHandler completeCampaignActivationHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new CompleteCampaignActivationHandler(
        repository, lifecyclePort, idGenerator, transactions, clock);
  }

  @Bean
  CloseCampaignHandler closeCampaignHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new CloseCampaignHandler(repository, lifecyclePort, idGenerator, transactions, clock);
  }

  @Bean
  AdjustOfferAllocationHandler adjustOfferAllocationHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new AdjustOfferAllocationHandler(
        repository, lifecyclePort, idGenerator, transactions, clock);
  }
}
