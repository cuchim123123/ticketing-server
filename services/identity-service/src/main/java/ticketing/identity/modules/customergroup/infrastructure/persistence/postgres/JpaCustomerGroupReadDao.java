package ticketing.identity.modules.customergroup.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Objects;
import java.util.UUID;
import ticketing.identity.modules.customergroup.application.models.CustomerGroupSummary;
import ticketing.identity.modules.customergroup.application.ports.outbound.CustomerGroupReadPort;

public final class JpaCustomerGroupReadDao implements CustomerGroupReadPort {
  private final SpringDataCustomerGroupReadOperations readOps;

  public JpaCustomerGroupReadDao(SpringDataCustomerGroupReadOperations readOps) {
    this.readOps = Objects.requireNonNull(readOps, "readOps required");
  }

  @Override
  public List<CustomerGroupSummary> listAllSummaries() {
    return readOps.findAllGroupRows().stream()
        .map(
            row ->
                new CustomerGroupSummary(
                    UUID.fromString(String.valueOf(row[0])),
                    String.valueOf(row[1]),
                    String.valueOf(row[2]),
                    String.valueOf(row[3]),
                    ((Number) row[4]).longValue()))
        .toList();
  }
}
