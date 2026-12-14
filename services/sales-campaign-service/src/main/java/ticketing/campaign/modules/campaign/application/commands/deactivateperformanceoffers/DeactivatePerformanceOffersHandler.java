package ticketing.campaign.modules.campaign.application.commands.deactivateperformanceoffers;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignIdGenerator;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignLifecyclePort;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionMode;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignStatus;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

/**
 * AUD-22: Atomically deactivates ONLY offers belonging to a cancelled performance inside an
 * inbox-deduplicated transaction, keeping multi-performance campaigns ACTIVE and preserving
 * unaffected performances' waiting rooms and dedicated allocations whenever other ACTIVE offers
 * remain.
 */
public final class DeactivatePerformanceOffersHandler {
  private final SalesCampaignRepository repository;
  private final CampaignLifecyclePort lifecyclePort;
  private final CampaignIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public DeactivatePerformanceOffersHandler(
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

  public DeactivatePerformanceOffersResult handle(DeactivatePerformanceOffersCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID msgId = command.messageId() != null ? command.messageId() : idGenerator.nextMessageId();
    UUID opId = command.operationId() != null ? command.operationId() : msgId;
    String reason =
        command.reason() == null || command.reason().isBlank()
            ? "PERFORMANCE_CANCELLED"
            : escapeJson(command.reason().trim());
    return transactions.execute(
        () -> {
          if (!lifecyclePort.recordInboxOnce(
              msgId, "event-catalog-service", opId, "CancelPerformanceCampaigns", now)) {
            return new DeactivatePerformanceOffersResult(command.performanceId(), 0, 0, true);
          }
          int closedCount = 0;
          int partialCount = 0;
          for (UUID campId : command.campaignIds()) {
            Optional<SalesCampaign> opt = repository.findByIdForUpdate(new CampaignId(campId));
            if (opt.isEmpty()) {
              continue;
            }
            SalesCampaign campaign = opt.get();
            CampaignStatus priorStatus = campaign.status();
            if (priorStatus != CampaignStatus.ACTIVATING && priorStatus != CampaignStatus.ACTIVE) {
              continue;
            }
            List<UUID> deactivatedOfferIds =
                campaign.deactivateOffersForPerformance(command.performanceId(), now);
            if (deactivatedOfferIds.isEmpty() && campaign.status() == priorStatus) {
              continue;
            }
            SalesCampaign saved = repository.save(campaign);
            boolean campaignClosed = saved.status() == CampaignStatus.CLOSED;
            String payload =
                "{\"campaignId\":\""
                    + saved.id().value()
                    + "\",\"eventId\":\""
                    + saved.eventId()
                    + "\",\"name\":\""
                    + escapeJson(saved.name())
                    + "\",\"status\":\""
                    + saved.status().name()
                    + "\",\"visibility\":\""
                    + saved.eligibilityPolicy().visibility().name()
                    + "\",\"revision\":"
                    + saved.revision()
                    + ",\"reason\":\""
                    + reason
                    + "\",\"performanceIds\":[\""
                    + command.performanceId()
                    + "\"],\"reclaimOnlyUncommittedDedicated\":true,\"preserveHeldAndSold\":true}";
            // Always scope Inventory reclamation strictly to the cancelled performance!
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
            if (campaignClosed) {
              closedCount++;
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
            } else {
              partialCount++;
              lifecyclePort.enqueueOutbox(
                  idGenerator.nextMessageId(),
                  "SalesCampaign",
                  saved.id().value(),
                  saved.version(),
                  "CampaignPerformanceOffersDeactivated",
                  "KAFKA",
                  "campaign.events",
                  saved.id().value().toString(),
                  opId,
                  opId,
                  payload,
                  now);
            }
          }
          return new DeactivatePerformanceOffersResult(
              command.performanceId(), closedCount, partialCount, false);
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
