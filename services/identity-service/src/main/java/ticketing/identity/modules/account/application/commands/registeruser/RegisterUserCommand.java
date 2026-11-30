package ticketing.identity.modules.account.application.commands.registeruser;

public record RegisterUserCommand(String email, String displayName, String rawPassword) {
  @Override
  public String toString() {
    return "RegisterUserCommand[email=" + email + ", displayName=" + displayName + "]";
  }
}
