package ticketing.identity.modules.account.application.commands.revokesession;

public record RevokeSessionCommand(String rawRefreshToken) {
  @Override
  public String toString() {
    return "RevokeSessionCommand[REDACTED]";
  }
}
