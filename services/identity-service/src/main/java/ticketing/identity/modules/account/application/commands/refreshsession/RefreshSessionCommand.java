package ticketing.identity.modules.account.application.commands.refreshsession;

public record RefreshSessionCommand(String rawRefreshToken) {
  @Override
  public String toString() {
    return "RefreshSessionCommand[REDACTED]";
  }
}
