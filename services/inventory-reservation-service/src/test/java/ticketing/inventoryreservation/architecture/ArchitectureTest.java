package ticketing.inventoryreservation.architecture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.tngtech.archunit.core.importer.ClassFileImporter;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class ArchitectureTest {
  @TempDir Path scratch;

  @Test
  void productionSourcesAndClassesRespectArchitecture() throws Exception {
    var base = System.getProperty("architecture.basePackage");
    var sources = Path.of(System.getProperty("architecture.sourceDirectory"));
    var output = Path.of(System.getProperty("architecture.outputDirectory"));
    var javaFiles = JavaSources.find(sources, ".java");
    var classFiles = JavaSources.find(output, ".class");
    var classes =
        classFiles.isEmpty()
            ? List.<com.tngtech.archunit.core.domain.JavaClass>of()
            : new ClassFileImporter().importPath(output).stream().toList();
    assertEquals(classFiles.size(), classes.size(), "Every owned class file must be classified");
    assertEquals(javaFiles.isEmpty(), classes.isEmpty(), "Source and bytecode inventory disagree");
    var violations = new ArchitectureChecks(base).inspect(classes);
    if (!javaFiles.isEmpty()) {
      try (var compiler = new JavaSources(javaFiles, scratch)) {
        compiler.examine(new SourceRules(base, sources, violations), javaFiles);
      }
    }
    System.out.printf(
        "Architecture inventory: %d Java files, %d classes%n", javaFiles.size(), classes.size());
    assertTrue(violations.isEmpty(), () -> String.join(System.lineSeparator(), violations));
  }
}
