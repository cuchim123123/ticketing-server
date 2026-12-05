package ticketing.admission.modules.waitingroom.application.commands.expiregrants;

public record ExpireGrantsCommand(int batchLimit) {
  public ExpireGrantsCommand {
    batchLimit = batchLimit <= 0 ? 500 : Math.min(batchLimit, 5_000);
  }
}
