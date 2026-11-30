package ticketing.campaign.modules.campaign.application.exceptions;

public final class CampaignNotFoundException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public CampaignNotFoundException(String message) {
    super(message);
  }
}
