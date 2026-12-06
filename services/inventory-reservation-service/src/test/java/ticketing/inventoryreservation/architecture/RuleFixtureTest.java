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
  void checksClassEdgesAndErasedImportsIndependently() throws Exception {
    var issues =
        inspect(
            feature(
                "booking.application.ports",
                "ReadPort",
                """
            import java.io.File;
            public interface ReadPort { java.sql.Connection read(); }
            """));
    assertTrue(issues.contains("A1 source ReadPort.java -> java.io.File"), issues::toString);
    assertTrue(
        issues.stream()
            .anyMatch(
                issue ->
                    issue.startsWith(
                        "A1 Method <fixture.service.modules.booking.application.ports.ReadPort.read()> has return type <java.sql.Connection>")),
        issues::toString);
  }

  @Test
  void detectsPackageCyclesWithoutClassCycles() throws Exception {
    var issues =
        inspect(
            feature(
                "booking.domain.policies.left",
                "LeftPolicy",
                """
            public record LeftPolicy(fixture.service.modules.booking.domain.policies.right.RightRule rule) {}
            """),
            feature("booking.domain.policies.left", "LeftRule", "public record LeftRule() {}"),
            feature(
                "booking.domain.policies.right",
                "RightPolicy",
                """
            public record RightPolicy(fixture.service.modules.booking.domain.policies.left.LeftRule rule) {}
            """),
            feature("booking.domain.policies.right", "RightRule", "public record RightRule() {}"));
    expect(issues, "A3 package cycle", "booking.domain.policies.right");
    assertTrue(
        issues.stream().noneMatch(issue -> issue.startsWith("A3 dependency cycle")),
        issues::toString);
  }

  @Test
  void allowsRegexAndRejectsImplicitShuffle() throws Exception {
    var issues =
        inspect(
            feature(
                "booking.domain.valueobjects",
                "Label",
                """
            public record Label(String text) {
              public boolean matches() { return java.util.regex.Pattern.matches("[a-z]+", text); }
            }
            """),
            feature(
                "booking.domain.policies",
                "OrderPolicy",
                """
            public final class OrderPolicy {
              public void implicit(java.util.List<String> items) { java.util.Collections.shuffle(items); }
              public void explicit(java.util.List<String> items, java.util.random.RandomGenerator random) {
                java.util.Collections.shuffle(items, random);
              }
            }
            """));
    expect(issues, "A6 ambient call", "OrderPolicy.implicit");
    assertTrue(issues.size() == 1, issues::toString);
  }

  @Test
  void rejectsOuterDependenciesIncludingUnusedImportsAndInlinedConstants() throws Exception {
    var issues =
        inspect(
            new ArchitectureFixture("jakarta.persistence", "Entity", "public @interface Entity {}"),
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

  @Test
  void rejectsUnboundedExecutorsAndSupportsJava21PatternMatching() throws Exception {
    var issues =
        inspect(
            feature(
                "booking.domain.policies",
                "ClassificationPolicy",
                """
            public final class ClassificationPolicy {
              public String label(Object input) {
                return switch (input) {
                  case String text -> text;
                  case Integer count -> count.toString();
                  default -> "other";
                };
              }
            }
            """),
            feature(
                "booking.infrastructure.workers",
                "LeakyPool",
                """
            import java.util.concurrent.ExecutorService;
            import java.util.concurrent.Executors;
            public final class LeakyPool {
              public ExecutorService create() { return Executors.newCachedThreadPool(); }
            }
            """));
    expect(issues, "A6 unbounded executor", "LeakyPool");
    assertTrue(
        issues.stream().noneMatch(issue -> issue.contains("ClassificationPolicy")),
        issues::toString);
  }

  @Test
  void rejectsConsistencyProtocolBypassesSyncAdaptersScheduledPoolsAndLegacyHandle()
      throws Exception {
    var issues =
        inspect(
            feature(
                "inventory.application.ports.outbound",
                "FifoHandoffQueuePort",
                "public interface FifoHandoffQueuePort { void send(); }"),
            feature(
                "inventory.application.ports.outbound",
                "InventoryLaneEnginePort",
                "public interface InventoryLaneEnginePort { void executeCommit(); }"),
            feature(
                "inventory.application.commands.bypasscommit",
                "BypassCommitHandler",
                """
            import fixture.service.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
            import fixture.service.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
            public final class BypassCommitHandler {
              private final InventoryLaneEnginePort engine;
              private final FifoHandoffQueuePort queue;
              public BypassCommitHandler(InventoryLaneEnginePort e, FifoHandoffQueuePort q) {
                this.engine = e;
                this.queue = q;
              }
              public void handle() { engine.executeCommit(); queue.send(); }
            }
            """),
            feature(
                "inventory.infrastructure.dynamodb",
                "SynchronizedJournalAdapter",
                """
            public final class SynchronizedJournalAdapter {
              private final Object monitor = new Object();
              public synchronized void applyMethod() {}
              public void applyBlock() { synchronized (monitor) {} }
            }
            """),
            feature(
                "inventory.infrastructure.workers",
                "DirectMutatingWorker",
                """
            import java.util.concurrent.Executors;
            import java.util.concurrent.ScheduledExecutorService;
            import fixture.service.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
            public final class DirectMutatingWorker {
              private final InventoryLaneEnginePort engine;
              public DirectMutatingWorker(InventoryLaneEnginePort engine) { this.engine = engine; }
              public ScheduledExecutorService pool() { return Executors.newScheduledThreadPool(2); }
              public void mutateDirectly() { engine.executeCommit(); }
            }
            """));
    expect(issues, "A7 handler must expose public execute() only", "BypassCommitHandler");
    expect(
        issues,
        "A7 command handler must not directly access FifoHandoffQueuePort",
        "BypassCommitHandler");
    expect(
        issues,
        "A7 mutating command handler must use DurableMutationPublisherPort and LaneOwnershipPort",
        "BypassCommitHandler");
    expect(issues, "A7 synchronized distributed adapter method", "SynchronizedJournalAdapter");
    expect(issues, "A7 synchronized block in distributed adapter", "SynchronizedJournalAdapter");
    expect(issues, "A6 unbounded executor", "DirectMutatingWorker");
    expect(
        issues,
        "A7 worker must not invoke mutating InventoryLaneEnginePort directly",
        "DirectMutatingWorker");
  }

  @Test
  void rejectsVirtualThreadExecutorAndUntypedProtobufStruct() throws Exception {
    var issues =
        inspect(
            new ArchitectureFixture(
                "com.google.protobuf", "Struct", "public final class Struct {}"),
            feature(
                "booking.infrastructure.workers",
                "VirtualPool",
                """
                import java.util.concurrent.ExecutorService;
                import java.util.concurrent.Executors;
                public final class VirtualPool {
                  public ExecutorService create() { return Executors.newVirtualThreadPerTaskExecutor(); }
                }
                """),
            feature(
                "booking.infrastructure.grpc",
                "UntypedServer",
                """
                import com.google.protobuf.Struct;
                public final class UntypedServer {
                  public Struct handle(Struct input) { return input; }
                }
                """));
    expect(issues, "A6 unbounded executor", "VirtualPool");
    expect(issues, "A6 untyped gRPC Struct forbidden", "UntypedServer");
  }

  @Test
  void rejectsProductionTestDoubles() throws Exception {
    var issues =
        inspect(
            feature(
                "booking.infrastructure.store",
                "InMemoryBookingStore",
                "public final class InMemoryBookingStore {}"),
            feature(
                "booking.infrastructure.gateway",
                "LocalPaymentGateway",
                "public final class LocalPaymentGateway {}"));
    expect(issues, "A6 test double forbidden in production", "InMemoryBookingStore");
    expect(issues, "A6 test double forbidden in production", "LocalPaymentGateway");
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
