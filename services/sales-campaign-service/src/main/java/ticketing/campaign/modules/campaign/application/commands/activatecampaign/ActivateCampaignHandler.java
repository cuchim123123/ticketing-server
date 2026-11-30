package ticketing.campaign.modules.campaign.application.commands.activatecampaign;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import ticketing.campaign.modules.campaign.application.exceptions.CampaignNotFoundException;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignIdGenerator;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignLifecyclePort;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionMode;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignStatus;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

public final class ActivateCampaignHandler {
  private final SalesCampaignRepository repository;
  private final CampaignLifecyclePort lifecyclePort;
  private final CampaignIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public ActivateCampaignHandler(
      SalesCampaignRepository repository,
      CampaignLifecyclePort lifecyclePort,
      CampaignIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.lifecyclePort = Objects.requireNonNull(lifecyclePort, "lifecyclePort required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ActivateCampaignResult handle(ActivateCampaignCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID opId = command.operationId() != null ? command.operationId() : idGenerator.nextMessageId();
    return transactions.execute(
        () -> {
          SalesCampaign campaign =
              repository
                  .findById(new CampaignId(command.campaignId()))
                  .orElseThrow(
                      () ->
                          new CampaignNotFoundException(
                              "Campaign not found: " + command.campaignId()));
          boolean wasDraft = campaign.status() == CampaignStatus.DRAFT;
          campaign.beginActivation(now);
          SalesCampaign saved = repository.save(campaign);
          boolean controlled = saved.admissionPolicy().mode() == AdmissionMode.CONTROLLED;
          Set<String> required =
              controlled ? Set.of("INVENTORY", "ADMISSION") : Set.of("INVENTORY");
          if (wasDraft) {
            String payload =
                "{\"campaignId\":\""
                    + saved.id().value()
                    + "\",\"revision\":"
                    + saved.revision()
                    + ",\"admissionMode\":\""
                    + saved.admissionPolicy().mode().name()
                    + "\",\"offerCount\":"
                    + saved.offers().size()
                    + "}";
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "SalesCampaign",
                saved.id().value(),
                saved.version(),
                "PrepareCampaignAllocation",
                "SQS",
                "inventory.commands.fifo",
                "campaign:" + saved.id().value(),
                opId,
                opId,
                payload,
                now);
            if (controlled) {
              lifecyclePort.enqueueOutbox(
                  idGenerator.nextMessageId(),
                  "SalesCampaign",
                  saved.id().value(),
                  saved.version(),
                  "PrepareWaitingRoom",
                  "SQS",
                  "admission.commands.fifo",
                  "campaign:" + saved.id().value(),
                  opId,
                  opId,
                  payload,
                  now);
            }
          }
          return new ActivateCampaignResult(
              saved.id().value(),
              saved.status().name(),
              saved.revision(),
              opId,
              required,
              saved.updatedAt());
        });
  }
}
