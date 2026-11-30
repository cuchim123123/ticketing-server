package ticketing.identity.modules.account.application.commands.authenticateuser;

public record AuthenticateUserCommand(String email, String rawPassword) {
  @Override
  public String toString() {
    return "AuthenticateUserCommand[email=" + email + "]";
  }
}
