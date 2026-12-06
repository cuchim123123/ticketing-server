package ticketing.payment.modules.payment.application.ports.outbound;

public interface PaymentMetricsPort {
  void recordQuarantined();

  void recordAttempt(String providerCode, String outcome);

  void recordSafeReleaseAuthorized();

  void recordRefundSucceeded(String providerCode);

  static PaymentMetricsPort noop() {
    return new PaymentMetricsPort() {
      @Override
      public void recordQuarantined() {}

      @Override
      public void recordAttempt(String providerCode, String outcome) {}

      @Override
      public void recordSafeReleaseAuthorized() {}

      @Override
      public void recordRefundSucceeded(String providerCode) {}
    };
  }
}
