package ticketing.projection.modules.readmodel.domain.valueobjects;

public record LaneOfferStock(int laneId, int availableSourceStock, Integer remainingOfferQuota) {
  public int effectiveLaneAvailable() {
    int stock = Math.max(0, availableSourceStock);
    if (remainingOfferQuota == null) {
      return stock;
    }
    return Math.min(stock, Math.max(0, remainingOfferQuota));
  }
}
