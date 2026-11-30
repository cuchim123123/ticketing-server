package ticketing.campaign.modules.campaign.domain.exceptions;

public final class CampaignDomainException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public CampaignDomainException(String message) {
    super(message);
  }
}
