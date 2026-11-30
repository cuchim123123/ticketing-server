package ticketing.identity.modules.account.presentation.http.revokesession;

import jakarta.validation.constraints.NotBlank;

public record RevokeSessionRequest(@NotBlank String refreshToken) {}
