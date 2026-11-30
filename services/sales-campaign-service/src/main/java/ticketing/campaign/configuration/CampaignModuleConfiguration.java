package ticketing.campaign.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ticketing.campaign.modules.campaign.application.commands.amendcampaigndraft.AmendCampaignDraftHandler;
import ticketing.campaign.modules.campaign.application.commands.amendcampaignofferdraft.AmendCampaignOfferDraftHandler;
import ticketing.campaign.modules.campaign.application.commands.configurecampaignoffer.ConfigureCampaignOfferHandler;
import ticketing.campaign.modules.campaign.application.commands.createcampaign.CreateCampaignHandler;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignIdGenerator;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.application.queries.getcampaign.GetCampaignHandler;
import ticketing.campaign.modules.campaign.application.queries.listcampaignoffers.ListCampaignOffersHandler;
import ticketing.campaign.modules.campaign.application.queries.listeventcampaigns.ListEventCampaignsHandler;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignUuidGenerator;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.JpaSalesCampaignRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOfferRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignRevisionRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataSalesCampaignRepository;

@Configuration
public class CampaignModuleConfiguration {
  @Bean
  Clock systemClock() {
    return Clock.systemUTC();
  }

  @Bean
  HmacJwtVerifier hmacJwtVerifier(SecurityProperties props, ObjectMapper objectMapper) {
    return new HmacJwtVerifier(props.issuer(), props.signingSecret(), objectMapper);
  }

  @Bean
  BearerTokenFilter bearerTokenFilter(HmacJwtVerifier jwtVerifier, Clock clock) {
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
  CampaignIdGenerator campaignIdGenerator() {
    return new CampaignUuidGenerator();
  }

  @Bean
  CreateCampaignHandler createCampaignHandler(
      SalesCampaignRepository repository, CampaignIdGenerator idGenerator, Clock clock) {
    return new CreateCampaignHandler(repository, idGenerator, clock);
  }

  @Bean
  AmendCampaignDraftHandler amendCampaignDraftHandler(
      SalesCampaignRepository repository, Clock clock) {
    return new AmendCampaignDraftHandler(repository, clock);
  }

  @Bean
  ConfigureCampaignOfferHandler configureCampaignOfferHandler(
      SalesCampaignRepository repository, CampaignIdGenerator idGenerator, Clock clock) {
    return new ConfigureCampaignOfferHandler(repository, idGenerator, clock);
  }

  @Bean
  AmendCampaignOfferDraftHandler amendCampaignOfferDraftHandler(
      SalesCampaignRepository repository, Clock clock) {
    return new AmendCampaignOfferDraftHandler(repository, clock);
  }

  @Bean
  GetCampaignHandler getCampaignHandler(SalesCampaignRepository repository) {
    return new GetCampaignHandler(repository);
  }

  @Bean
  ListEventCampaignsHandler listEventCampaignsHandler(SalesCampaignRepository repository) {
    return new ListEventCampaignsHandler(repository);
  }

  @Bean
  ListCampaignOffersHandler listCampaignOffersHandler(SalesCampaignRepository repository) {
    return new ListCampaignOffersHandler(repository);
  }
}
