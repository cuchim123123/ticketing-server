package ticketing.inventoryreservation.architecture;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.library.dependencies.SliceAssignment;
import com.tngtech.archunit.library.dependencies.SliceIdentifier;
import com.tngtech.archunit.library.dependencies.SlicesRuleDefinition;
import java.util.Set;
import java.util.function.Function;

final class DependencyCycles {
  private DependencyCycles() {}

  static void examine(JavaClasses classes, Set<String> violations) {
    examineSlices(
        classes, violations, "dependency cycle", type -> type.getName().split("\\$", 2)[0]);
    examineSlices(classes, violations, "package cycle", JavaClass::getPackageName);
  }

  private static void examineSlices(
      JavaClasses classes,
      Set<String> violations,
      String label,
      Function<JavaClass, String> partition) {
    var slices =
        new SliceAssignment() {
          @Override
          public SliceIdentifier getIdentifierOf(JavaClass type) {
            return SliceIdentifier.of(partition.apply(type));
          }

          @Override
          public String getDescription() {
            return label;
          }
        };
    SlicesRuleDefinition.slices()
        .assignedFrom(slices)
        .should()
        .beFreeOfCycles()
        .allowEmptyShould(true)
        .evaluate(classes)
        .getFailureReport()
        .getDetails()
        .forEach(details -> violations.add("A3 " + label + ": " + details));
  }
}
