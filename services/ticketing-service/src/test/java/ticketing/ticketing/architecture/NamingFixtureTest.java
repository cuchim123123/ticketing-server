package ticketing.ticketing.architecture;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static ticketing.ticketing.architecture.ArchitectureFixture.feature;
import static ticketing.ticketing.architecture.RuleFixtureTest.expect;

import java.nio.file.Path;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class NamingFixtureTest {
  @TempDir Path scratch;

  @Test
  void rejectsNamedMemberModelAndCommandButAllowsPrivateHelper() throws Exception {
    var issues =
        inspect(
            feature(
                "booking.domain.valueobjects",
                "Envelope",
                """
                public final class Envelope {
                  public record CustomerVO(String text) {}
                  private record Piece(String text) {}
                }
                """),
            feature(
                "booking.application.commands.inspect",
                "InspectHandler",
                """
                public final class InspectHandler {
                  public record InspectCommand(String text) {}
                  private record Work(String text) {}
                }
                """));
    assertTrue(
        issues.equals(
            Set.of(
                "A5 artificial domain suffix:"
                    + " fixture.service.modules.booking.domain.valueobjects.Envelope$CustomerVO",
                "A5 application role requires its own file:"
                    + " fixture.service.modules.booking.application.commands.inspect.InspectHandler$InspectCommand")),
        issues::toString);
  }

  @Test
  void acceptsJavaBusinessNamesAndPureTypes() throws Exception {
    var issues =
        inspect(
            feature("booking.domain.aggregates", "Booking", "public final class Booking {}"),
            feature("booking.domain.entities", "Ticket", "public final class Ticket {}"),
            feature("booking.domain.valueobjects", "Email", "public record Email(String value) {}"),
            feature(
                "booking.domain.valueobjects",
                "BookingId",
                "public record BookingId(String value) {}"),
            feature(
                "booking.domain.valueobjects",
                "Identity",
                "public record Identity(String value) {}"),
            feature(
                "booking.domain.valueobjects",
                "Money",
                """
                public final class Money {
                  private final int value;
                  public Money(int value) { this.value = value; }
                  public int amount() { return value; }
                }
                """),
            feature(
                "booking.domain.events", "BookingConfirmed", "public record BookingConfirmed() {}"),
            feature(
                "booking.domain.policies",
                "CancellationPolicy",
                "public interface CancellationPolicy {}"),
            feature(
                "booking.domain.exceptions",
                "InvalidEmailException",
                """
                public final class InvalidEmailException extends RuntimeException {}
                """),
            feature(
                "booking.application.ports",
                "BookingRepository",
                """
                public interface BookingRepository {}
                """),
            feature(
                "booking.infrastructure.persistence.jpa",
                "BookingEntity",
                "public final class BookingEntity {}"),
            feature(
                "booking.infrastructure.persistence.jpa",
                "BookingJpaEntity",
                "public final class BookingJpaEntity {}"),
            feature(
                "booking.infrastructure.persistence.jpa",
                "BookingPersistenceMapper",
                """
                import fixture.service.modules.booking.domain.aggregates.Booking;
                public final class BookingPersistenceMapper {
                  public Booking map(BookingJpaEntity row) { return new Booking(); }
                }
                """));
    assertTrue(issues.isEmpty(), issues::toString);
  }

  @Test
  void rejectsRoleSuffixesAndMisplacedTypes() throws Exception {
    var issues =
        inspect(
            feature(
                "booking.domain.aggregates",
                "BookingAggregate",
                "public record BookingAggregate() {}"),
            feature(
                "booking.domain.aggregates",
                "BookingAggregateRoot",
                "public record BookingAggregateRoot() {}"),
            feature("booking.domain.entities", "TicketEntity", "public record TicketEntity() {}"),
            feature("booking.domain.valueobjects", "EmailVO", "public record EmailVO() {}"),
            feature(
                "booking.domain.valueobjects",
                "MoneyValueObject",
                "public record MoneyValueObject() {}"),
            feature(
                "booking.application.models",
                "BookingJpaEntity",
                "public record BookingJpaEntity() {}"),
            feature(
                "booking.application.commands.cancelbooking",
                "CancelBooking",
                "public record CancelBooking() {}"),
            feature(
                "booking.domain.valueobjects",
                "Money",
                """
                public final class Money {
                  private int cents;
                  public void setCents(int cents) { this.cents = cents; }
                }
                """),
            feature(
                "booking.domain.entities",
                "Ticket",
                """
                public final class Ticket {
                  public void setState(String state) {}
                }
                """),
            feature("booking.domain.aggregates", "Utils", "public final class Utils {}"),
            new ArchitectureFixture(
                "fixture.service.misc", "Shortcut", "public final class Shortcut {}"));
    for (var type :
        Set.of(
            "BookingAggregate",
            "BookingAggregateRoot",
            "TicketEntity",
            "EmailVO",
            "MoneyValueObject",
            "BookingJpaEntity",
            "CancelBooking",
            "Money.setCents",
            "Ticket.setState",
            "Utils")) {
      expect(issues, "A5", type);
    }
    expect(issues, "A3", "Shortcut");
    assertTrue(
        issues.contains(
            "A5 artificial domain suffix:"
                + " fixture.service.modules.booking.domain.aggregates.BookingAggregate"),
        issues::toString);
  }

  private Set<String> inspect(ArchitectureFixture... fixtures) throws Exception {
    return FixtureRunner.inspect(scratch, fixtures);
  }
}
