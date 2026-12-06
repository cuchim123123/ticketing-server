package ticketing.campaign.modules.campaign.application.commands.closecampaign;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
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

public final class CloseCampaignHandler {
  private final SalesCampaignRepository repository;
  private final CampaignLifecyclePort lifecyclePort;
  private final CampaignIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public CloseCampaignHandler(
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

  public CloseCampaignResult handle(CloseCampaignCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID opId = command.operationId() != null ? command.operationId() : idGenerator.nextMessageId();
    String reason =
        command.reason() == null || command.reason().isBlank()
            ? "EARLY_ORGANIZER_CLOSE"
            : escapeJson(command.reason().trim());
    return transactions.execute(
        () -> {
          SalesCampaign campaign =
              repository
                  .findByIdForUpdate(new CampaignId(command.campaignId()))
                  .orElseThrow(
                      () ->
                          new CampaignNotFoundException(
                              "Campaign not found: " + command.campaignId()));
          boolean firstClose = campaign.status() != CampaignStatus.CLOSED;
          campaign.closeEarly(now);
          SalesCampaign saved = repository.save(campaign);
          if (firstClose) {
            StringBuilder perfIds = new StringBuilder("[");
            java.util.Set<UUID> uniquePerfs = new java.util.LinkedHashSet<>();
            for (var offer : saved.offers()) {
              uniquePerfs.add(offer.performanceId());
            }
            boolean firstPerf = true;
            for (UUID pId : uniquePerfs) {
              if (!firstPerf) {
                perfIds.append(',');
              }
              firstPerf = false;
              perfIds.append('"').append(pId).append('"');
            }
            perfIds.append(']');
            String payload =
                "{\"campaignId\":\""
                    + saved.id().value()
                    + "\",\"eventId\":\""
                    + saved.eventId()
                    + "\",\"name\":\""
                    + escapeJson(saved.name())
                    + "\",\"status\":\"CLOSED\",\"visibility\":\""
                    + saved.eligibilityPolicy().visibility().name()
                    + "\",\"revision\":"
                    + saved.revision()
                    + ",\"reason\":\""
                    + reason
                    + "\",\"performanceIds\":"
                    + perfIds
                    + ",\"reclaimOnlyUncommittedDedicated\":true,\"preserveHeldAndSold\":true}";
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "SalesCampaign",
                saved.id().value(),
                saved.version(),
                "CloseCampaignAllocation",
                "SQS",
                "inventory.commands.fifo",
                "campaign:" + saved.id().value(),
                opId,
                opId,
                payload,
                now);
            if (saved.admissionPolicy().mode() == AdmissionMode.CONTROLLED) {
              lifecyclePort.enqueueOutbox(
                  idGenerator.nextMessageId(),
                  "SalesCampaign",
                  saved.id().value(),
                  saved.version(),
                  "CloseWaitingRoom",
                  "SQS",
                  "admission.commands.fifo",
                  "campaign:" + saved.id().value(),
                  opId,
                  opId,
                  payload,
                  now);
            }
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "SalesCampaign",
                saved.id().value(),
                saved.version(),
                "CampaignClosed",
                "KAFKA",
                "campaign.events",
                saved.id().value().toString(),
                opId,
                opId,
                payload,
                now);
          }
          return new CloseCampaignResult(
              saved.id().value(), saved.status().name(), saved.revision(), true, saved.updatedAt());
        });
  }

  private static String escapeJson(String raw) {
    if (raw == null) {
      return "";
    }
    StringBuilder out = new StringBuilder(raw.length() + 8);
    for (int i = 0; i < raw.length(); i++) {
      char c = raw.charAt(i);
      switch (c) {
        case '\\' -> out.append("\\\\");
        case '"' -> out.append("\\\"");
        case '\n' -> out.append("\\n");
        case '\r' -> out.append("\\r");
        case '\t' -> out.append("\\t");
        default -> {
          if (c >= 0x20) {
            out.append(c);
          }
        }
      }
    }
    return out.toString();
  }
}
