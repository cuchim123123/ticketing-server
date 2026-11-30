package ticketing.identity.modules.account.presentation.http.refreshsession;

import jakarta.validation.constraints.NotBlank;

public record RefreshSessionRequest(@NotBlank String refreshToken) {}
