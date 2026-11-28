package ticketing.inventoryreservation.architecture;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static ticketing.inventoryreservation.architecture.ArchitectureFixture.feature;

import java.nio.file.Path;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class RuleFixtureTest {
  @TempDir Path scratch;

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
  }

  @Test
  void rejectsOuterDependenciesIncludingUnusedImportsAndInlinedConstants() throws Exception {
    var issues =
        inspect(
            new ArchitectureFixture("jakarta.persistence", "Entity", "public @interface Entity {}"),
            new ArchitectureFixture(
                "org.springframework.stereotype", "Component", "public @interface Component {}"),
            feature(
                "booking.domain.aggregates",
                "Booking",
                """
            import jakarta.persistence.Entity;
            import java.io.File;
            import fixture.service.modules.booking.infrastructure.persistence.jpa.Storage;
            @Entity public final class Booking {
              public int count() { return Storage.VERSION; }
            }
            """),
            feature(
                "booking.infrastructure.persistence.jpa",
                "Storage",
                """
            public final class Storage { public static final int VERSION = 1; }
            """),
            feature(
                "booking.application.commands.cancelbooking",
                "CancelBookingHandler",
                """
            @org.springframework.stereotype.Component
            public final class CancelBookingHandler {}
            """),
            feature(
                "booking.application.ports",
                "BookingRepository",
                """
            public interface BookingRepository {
              java.util.List<java.sql.Connection> leak();
            }
            """),
            new ArchitectureFixture(
                "fixture.service.sharedkernel",
                "PublicType",
                "public record PublicType(Bridge bridge) {}"),
            new ArchitectureFixture(
                "fixture.service.sharedkernel",
                "Bridge",
                "public record Bridge(java.sql.Connection handle) {}"),
            feature(
                "booking.application.models",
                "Input",
                """
            public record Input(fixture.service.sharedkernel.PublicType value) {}
            """),
            new ArchitectureFixture(
                "fixture.service.sharedkernel",
                "Shortcut",
                """
            public record Shortcut(fixture.service.modules.booking.infrastructure.persistence.jpa.Storage value) {}
            """));
    expect(issues, "A1 source", "java.io.File");
    expect(issues, "A1 source", "Storage");
    expect(issues, "A1", "jakarta.persistence.Entity");
    expect(issues, "A1", "org.springframework.stereotype.Component");
    expect(issues, "A1", "java.sql.Connection");
    expect(issues, "A1", "Bridge");
    expect(issues, "A2", "Shortcut");
  }

  @Test
  void rejectsCrossFeatureAccessAndIndirectCycle() throws Exception {
    var issues =
        inspect(
            feature("booking.domain.entities", "First", "public record First(Second edge) {}"),
            feature("booking.domain.entities", "Second", "public record Second(Third edge) {}"),
            feature("booking.domain.entities", "Third", "public record Third(First edge) {}"),
            feature(
                "tickets.application.models",
                "Input",
                """
            public record Input(fixture.service.modules.booking.domain.entities.First edge) {}
            """));
    expect(issues, "A3", "Input");
    expect(issues, "A3 dependency cycle", "Third");
  }

  @Test
  void rejectsAmbientCallsSqlAndSuppression() throws Exception {
    var issues =
        inspect(
            feature(
                "booking.application.commands.cancelbooking",
                "CancelBookingHandler",
                """
        @SuppressWarnings("all")
        public final class CancelBookingHandler {
          public String time() { return java.time.Instant.now().toString(); }
          public String env() { return System.getenv("VALUE"); }
          public String sql() { return "select column from tab"; }
        }
        """),
            feature(
                "booking.infrastructure.persistence.jdbc",
                "BookingQueryAdapter",
                """
            public final class BookingQueryAdapter {
              public String query() { return "select column from tab"; }
            }
            """));
    expect(issues, "A6 ambient call", "Instant.now");
    expect(issues, "A1", "System");
    expect(issues, "A6 SQL literal", "CancelBookingHandler");
    expect(issues, "A6 suppression", "CancelBookingHandler");
    assertTrue(
        issues.stream().noneMatch(issue -> issue.contains("BookingQueryAdapter")),
        issues::toString);
  }

  private Set<String> inspect(ArchitectureFixture... fixtures) throws Exception {
    return FixtureRunner.inspect(scratch, fixtures);
  }

  static void expect(Set<String> issues, String rule, String subject) {
    assertTrue(
        issues.stream().anyMatch(issue -> issue.startsWith(rule) && issue.contains(subject)),
        () -> rule + " should identify " + subject + " in " + issues);
  }
}
