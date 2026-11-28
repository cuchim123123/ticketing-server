package ticketing.inventoryreservation.architecture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.tngtech.archunit.core.importer.ClassFileImporter;
import java.nio.file.Path;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class ArchitectureTest {
  @TempDir Path scratch;

  @Test
  void productionSourcesAndClassesRespectArchitecture() throws Exception {
    var base = System.getProperty("architecture.basePackage");
    var project = Path.of(System.getProperty("architecture.projectDirectory"));
    var sources = project.toRealPath().resolve("src/main/java");
    var build = Path.of(System.getProperty("architecture.buildDirectory"));
    var output = Path.of(System.getProperty("architecture.outputDirectory"));
    var testOutput = Path.of(System.getProperty("architecture.testOutputDirectory"));
    var javaFiles =
        ProductionSources.inspect(
            project, Path.of(System.getProperty("architecture.sourceDirectory")), build);
    var classFiles = JavaSources.find(output, ".class");
    var classes = new ClassFileImporter().importPath(output);
    assertEquals(classFiles.size(), classes.size(), "Every owned class file must be classified");
    assertEquals(javaFiles.isEmpty(), classes.isEmpty(), "Source and bytecode inventory disagree");
    var violations = new ArchitectureChecks(base).inspect(classes);
    ArtifactOwnership.inspect(
        base,
        classes,
        System.getProperty("surefire.test.class.path"),
        Set.of(output.toAbsolutePath().normalize(), testOutput.toAbsolutePath().normalize()),
        violations);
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
