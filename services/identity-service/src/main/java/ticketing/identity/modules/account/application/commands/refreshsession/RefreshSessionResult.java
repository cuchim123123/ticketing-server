package ticketing.identity.modules.account.application.commands.refreshsession;

import java.time.Instant;

public record RefreshSessionResult(String accessToken, String refreshToken, Instant expiresAt) {}
