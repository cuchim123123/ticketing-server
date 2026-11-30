package ticketing.payment.modules.payment.domain.valueobjects;

public enum ProviderOutcomeClassification {
  CONFIRMED_COLLECTED,
  PENDING,
  DEFINITIVELY_FAILED,
  DEFINITIVELY_CANCELLED,
  EXPIRED_UNCOLLECTIBLE,
  UNKNOWN_OR_NOT_FOUND
}
