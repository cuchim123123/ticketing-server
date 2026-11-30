package ticketing.campaign.modules.campaign.domain.valueobjects;

import java.time.Instant;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;

public record AdmissionPolicy(
    AdmissionMode mode,
    QueueOrderPolicy queueOrderPolicy,
    Instant prequeueOpensAt,
    int permitTtlSeconds) {
  public static final int DEFAULT_PERMIT_TTL_SECONDS = 120;

  public AdmissionPolicy {
    if (mode == null) {
      throw new CampaignDomainException("Admission mode is required");
    }
    if (permitTtlSeconds < 1 || permitTtlSeconds > 3600) {
      throw new CampaignDomainException("permitTtlSeconds must be between 1 and 3600");
    }
    if (mode == AdmissionMode.DIRECT) {
      if (queueOrderPolicy != null || prequeueOpensAt != null) {
        throw new CampaignDomainException(
            "DIRECT admission must not define queueOrderPolicy or prequeueOpensAt");
      }
    } else {
      if (queueOrderPolicy == null) {
        throw new CampaignDomainException("CONTROLLED admission requires queueOrderPolicy");
      }
      if (prequeueOpensAt != null
          && queueOrderPolicy != QueueOrderPolicy.RANDOMIZED_PREQUEUE_THEN_FIFO) {
        throw new CampaignDomainException(
            "prequeueOpensAt is only valid with RANDOMIZED_PREQUEUE_THEN_FIFO");
      }
    }
  }

  public void validateAgainstWindow(SalesWindow window) {
    if (prequeueOpensAt != null && !prequeueOpensAt.isBefore(window.startsAt())) {
      throw new CampaignDomainException(
          "prequeueOpensAt must be strictly before campaign startsAt");
    }
  }
}
