package ticketing.booking.modules.booking.application.commands.sweepexpiredcheckouts;

public record SweepExpiredCheckoutsCommand(int batchLimit) {
  public SweepExpiredCheckoutsCommand {
    batchLimit = batchLimit <= 0 ? 200 : Math.min(batchLimit, 1_000);
  }
}
