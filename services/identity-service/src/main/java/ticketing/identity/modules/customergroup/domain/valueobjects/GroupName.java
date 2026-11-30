package ticketing.identity.modules.customergroup.domain.valueobjects;

import ticketing.identity.modules.customergroup.domain.exceptions.CustomerGroupDomainException;

public record GroupName(String value) {
  private static final int MAX_LENGTH = 120;

  public GroupName {
    if (value == null) {
      throw new CustomerGroupDomainException("Group name is required");
    }
    String trimmed = value.trim();
    if (trimmed.isEmpty() || trimmed.length() > MAX_LENGTH) {
      throw new CustomerGroupDomainException("Group name must be between 1 and 120 characters");
    }
    value = trimmed;
  }
}
