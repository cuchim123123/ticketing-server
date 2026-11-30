package ticketing.payment.modules.payment.domain.valueobjects;

public enum AttemptStatus {
  REGISTERED(true, false),
  DISPATCHING(true, false),
  PENDING(true, false),
  UNKNOWN(true, false),
  CONFIRMED_COLLECTED(false, false),
  DEFINITIVELY_FAILED(false, true),
  DEFINITIVELY_CANCELLED(false, true),
  EXPIRED_UNCOLLECTIBLE(false, true);

  private final boolean unresolved;
  private final boolean definitivelyNonCollectible;

  AttemptStatus(boolean unresolved, boolean definitivelyNonCollectible) {
    this.unresolved = unresolved;
    this.definitivelyNonCollectible = definitivelyNonCollectible;
  }

  public boolean isUnresolved() {
    return unresolved;
  }

  public boolean isDefinitivelyNonCollectible() {
    return definitivelyNonCollectible;
  }
}
