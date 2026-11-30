package ticketing.payment.modules.payment.presentation.http.getpaymentsessionbybooking;

import ticketing.payment.modules.payment.application.models.PaymentProviderView;

public record GetPaymentSessionByBookingResponse(PaymentProviderView.SessionView session) {}
