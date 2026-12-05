package ticketing.booking.modules.booking.application.commands.sweepcheckincloseexceptions;

public record SweepCheckInCloseExceptionsCommand(int batchLimit) {
  public SweepCheckInCloseExceptionsCommand {
    batchLimit = batchLimit <= 0 ? 200 : Math.min(batchLimit, 1_000);
  }
}
