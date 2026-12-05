package ticketing.inventoryreservation.modules.inventory.application.models;

public record DurablePublishOutcome(
    boolean acknowledged, long ackedThroughSeq, long epoch, String failureReason) {
  public static DurablePublishOutcome acked(long epoch, long ackedThroughSeq) {
    return new DurablePublishOutcome(true, ackedThroughSeq, epoch, null);
  }

  public static DurablePublishOutcome unacknowledged(
      long epoch, long ackedThroughSeq, String reason) {
    return new DurablePublishOutcome(false, ackedThroughSeq, epoch, reason);
  }
}
