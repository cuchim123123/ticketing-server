package ticketing.identity.modules.account.domain.valueobjects;

import java.util.Locale;
import java.util.regex.Pattern;
import ticketing.identity.modules.account.domain.exceptions.InvalidEmailException;

public record Email(String value) {
  private static final int MAX_LENGTH = 320;
  private static final Pattern FORMAT =
      Pattern.compile("^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$");

  public Email {
    if (value == null) {
      throw new InvalidEmailException("Email address is required");
    }
    String normalized = value.trim().toLowerCase(Locale.ROOT);
    if (normalized.isEmpty()
        || normalized.length() > MAX_LENGTH
        || !FORMAT.matcher(normalized).matches()) {
      throw new InvalidEmailException("Invalid email address format");
    }
    value = normalized;
  }
}
