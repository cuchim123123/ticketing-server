package ticketing.identity.modules.account.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.exceptions.IdentityDomainException;
import ticketing.identity.modules.account.domain.exceptions.InvalidEmailException;
import ticketing.identity.modules.account.domain.valueobjects.DisplayName;
import ticketing.identity.modules.account.domain.valueobjects.Email;
import ticketing.identity.modules.account.domain.valueobjects.PasswordHash;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;
import ticketing.identity.modules.account.domain.valueobjects.UserId;

final class UserDomainTest {
  private static final Instant NOW = Instant.parse("2026-11-29T12:00:00Z");

  @Test
  void normalizesEmailAndRedactsPasswordHashToString() {
    Email email = new Email("  Alice.Example@Ticket.IO  ");
    assertEquals("alice.example@ticket.io", email.value());
    assertThrows(InvalidEmailException.class, () -> new Email("not-an-email"));
    assertEquals("[REDACTED]", new PasswordHash("$2a$10$abcdef").toString());
  }

  @Test
  void enforcesRoleAssignmentAndPreventsRemovingLastRole() {
    User user =
        User.register(
            new UserId(UUID.fromString("01930000-0000-7000-8000-000000000101")),
            new Email("alice@example.com"),
            new DisplayName("Alice"),
            NOW);
    assertEquals(Set.of(RoleCode.CUSTOMER), user.roles());
    assertEquals(1L, user.eligibilityVersion());

    assertTrue(user.assignRole(RoleCode.ORGANIZER_ADMIN, NOW.plusSeconds(10)));
    assertEquals(2L, user.eligibilityVersion());
    assertFalse(user.assignRole(RoleCode.ORGANIZER_ADMIN, NOW.plusSeconds(20)));
    assertEquals(2L, user.eligibilityVersion());

    assertTrue(user.removeRole(RoleCode.CUSTOMER, NOW.plusSeconds(30)));
    assertEquals(3L, user.eligibilityVersion());
    assertThrows(
        IdentityDomainException.class,
        () -> user.removeRole(RoleCode.ORGANIZER_ADMIN, NOW.plusSeconds(40)));
  }
}
