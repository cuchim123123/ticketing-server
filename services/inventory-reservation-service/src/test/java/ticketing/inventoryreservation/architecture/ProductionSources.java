package ticketing.inventoryreservation.architecture;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

final class ProductionSources {
  private ProductionSources() {}

  static List<Path> inspect(Path project, Path configuredSource, Path build) throws IOException {
    var projectPath = project.toAbsolutePath().normalize();
    var realProject = project.toRealPath();
    var canonical = realProject.resolve("src/main/java");
    var source =
        Files.exists(configuredSource)
            ? configuredSource.toRealPath()
            : rebase(projectPath, realProject, configuredSource.toAbsolutePath().normalize());
    if (!source.equals(canonical)) {
      throw new AssertionError(
          "A7 production source root must be " + canonical + ": " + configuredSource);
    }
    if (Files.exists(canonical) && !canonical.toRealPath().equals(canonical)) {
      throw new AssertionError("A7 linked production source root: " + canonical);
    }
    var inputFiles =
        JavaSources.find(
            build.resolve("maven-status/maven-compiler-plugin/compile"), "inputFiles.lst");
    var generatedContracts =
        build.toAbsolutePath().normalize().resolve("generated-sources/protobuf");
    var realGeneratedContracts =
        Files.exists(generatedContracts) ? generatedContracts.toRealPath() : generatedContracts;
    var sources = JavaSources.find(canonical, ".java");
    Set<Path> expected = new HashSet<>(sources);
    Set<Path> compiled = new HashSet<>();
    for (var inventory : inputFiles) {
      for (var input : Files.readAllLines(inventory)) {
        if (!input.isBlank()) {
          var file = Path.of(input).toAbsolutePath().normalize();
          var actual = file.toRealPath();
          if (actual.startsWith(realGeneratedContracts)
              && actual.toString().replace('\\', '/').contains("/ticketing/contracts/")) {
            continue;
          }
          if (!expected.contains(actual)
              || !rebase(projectPath, realProject, file).equals(actual)) {
            throw new AssertionError(
                "A7 compiler input outside the owned production tree: " + file);
          }
          compiled.add(actual);
        }
      }
    }
    if (!compiled.equals(expected)) {
      expected.removeAll(compiled);
      throw new AssertionError("A7 source missing from Maven compiler inputs: " + expected);
    }
    return sources;
  }

  private static Path rebase(Path project, Path realProject, Path path) {
    return path.startsWith(project) ? realProject.resolve(project.relativize(path)) : path;
  }
}
