package ticketing.identity.modules.account.presentation.http.refreshsession;

import java.time.Instant;

public record RefreshSessionResponse(String accessToken, String refreshToken, Instant expiresAt) {}
