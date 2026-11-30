package ticketing.identity.modules.customergroup.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ticketing.identity.modules.customergroup.domain.aggregates.CustomerGroup;
import ticketing.identity.modules.customergroup.domain.exceptions.CustomerGroupDomainException;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupId;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupName;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupStatus;

final class CustomerGroupDomainTest {
  private static final Instant NOW = Instant.parse("2026-11-29T12:00:00Z");

  @Test
  void validatesGroupNameAndBlocksMembershipMutationWhenArchived() {
    assertThrows(CustomerGroupDomainException.class, () -> new GroupName("   "));
    CustomerGroup group =
        CustomerGroup.create(
            new GroupId(UUID.fromString("01930000-0000-7000-8000-000000000201")),
            new GroupName("  VIP Presale  "),
            "Verified fan club members",
            NOW);
    assertEquals("VIP Presale", group.name().value());
    assertEquals(GroupStatus.ACTIVE, group.status());

    group.update(null, null, GroupStatus.ARCHIVED, NOW.plusSeconds(60));
    assertThrows(CustomerGroupDomainException.class, group::ensureActive);
  }
}
