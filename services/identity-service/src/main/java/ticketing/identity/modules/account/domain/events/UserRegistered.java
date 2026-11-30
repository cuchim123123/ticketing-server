package ticketing.identity.modules.account.domain.events;

import java.time.Instant;
import ticketing.identity.modules.account.domain.valueobjects.Email;
import ticketing.identity.modules.account.domain.valueobjects.UserId;

public record UserRegistered(UserId userId, Email email, Instant occurredAt) {}
