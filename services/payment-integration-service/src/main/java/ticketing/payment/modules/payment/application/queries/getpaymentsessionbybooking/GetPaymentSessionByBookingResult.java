package ticketing.payment.modules.payment.application.queries.getpaymentsessionbybooking;

import ticketing.payment.modules.payment.application.models.PaymentProviderView;

public record GetPaymentSessionByBookingResult(PaymentProviderView.SessionView session) {}
