package ticketing.campaign.modules.campaign.application.commands.completecampaignactivation;

import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import ticketing.campaign.modules.campaign.application.exceptions.CampaignNotFoundException;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignIdGenerator;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignLifecyclePort;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;
import ticketing.campaign.modules.campaign.domain.valueobjects.AdmissionMode;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignStatus;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

public final class CompleteCampaignActivationHandler {
  private final SalesCampaignRepository repository;
  private final CampaignLifecyclePort lifecyclePort;
  private final CampaignIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public CompleteCampaignActivationHandler(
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

  public CompleteCampaignActivationResult handle(CompleteCampaignActivationCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    String participant =
        command.participant() == null ? "" : command.participant().trim().toUpperCase(Locale.ROOT);
    if (!"INVENTORY".equals(participant) && !"ADMISSION".equals(participant)) {
      throw new CampaignDomainException(
          "Unsupported activation participant: " + command.participant());
    }
    UUID msgId = command.messageId() != null ? command.messageId() : idGenerator.nextMessageId();
    UUID opId = command.operationId() != null ? command.operationId() : msgId;
    return transactions.execute(
        () -> {
          SalesCampaign campaign =
              repository
                  .findByIdForUpdate(new CampaignId(command.campaignId()))
                  .orElseThrow(
                      () ->
                          new CampaignNotFoundException(
                              "Campaign not found: " + command.campaignId()));
          boolean first =
              lifecyclePort.recordInboxOnce(
                  msgId, participant, opId, "CampaignActivationAck:" + participant, now);
          if (!first) {
            Set<String> acked =
                lifecyclePort.findAcknowledgedParticipants(
                    campaign.id().value(), campaign.revision());
            return new CompleteCampaignActivationResult(
                campaign.id().value(),
                campaign.status().name(),
                campaign.revision(),
                acked,
                true,
                campaign.updatedAt());
          }
          lifecyclePort.recordBarrierAck(
              campaign.id().value(), command.revision(), participant, opId, now);
          Set<String> required =
              campaign.admissionPolicy().mode() == AdmissionMode.CONTROLLED
                  ? Set.of("INVENTORY", "ADMISSION")
                  : Set.of("INVENTORY");
          Set<String> acked =
              lifecyclePort.findAcknowledgedParticipants(campaign.id().value(), command.revision());
          SalesCampaign saved = campaign;
          if (campaign.status() == CampaignStatus.ACTIVATING
              && command.revision() == campaign.revision()
              && acked.containsAll(required)) {
            campaign.completeActivation(command.revision(), now);
            saved = repository.save(campaign);
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "SalesCampaign",
                saved.id().value(),
                saved.version(),
                "CampaignActivated",
                "KAFKA",
                "campaign.events",
                saved.id().value().toString(),
                opId,
                opId,
                "{\"campaignId\":\""
                    + saved.id().value()
                    + "\",\"eventId\":\""
                    + saved.eventId()
                    + "\",\"name\":\""
                    + escapeJson(saved.name())
                    + "\",\"visibility\":\""
                    + saved.eligibilityPolicy().visibility().name()
                    + "\",\"revision\":"
                    + saved.revision()
                    + ",\"status\":\"ACTIVE\"}",
                now);
          }
          return new CompleteCampaignActivationResult(
              saved.id().value(),
              saved.status().name(),
              saved.revision(),
              acked,
              false,
              saved.updatedAt());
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
