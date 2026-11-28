package ticketing.inventoryreservation.architecture;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

final class FixtureRunner {
  private FixtureRunner() {}

  static Set<String> inspect(Path scratch, ArchitectureFixture... fixtures) throws IOException {
    var root = Files.createDirectory(scratch.resolve("sources"));
    var output = Files.createDirectory(scratch.resolve("classes"));
    List<Path> files = new ArrayList<>();
    List<Path> owned = new ArrayList<>();
    for (var fixture : fixtures) {
      var folder = Files.createDirectories(root.resolve(fixture.packageName().replace('.', '/')));
      var file =
          Files.writeString(folder.resolve(fixture.fileName() + ".java"), fixture.contents());
      files.add(file);
      if (fixture.packageName().startsWith(ArchitectureFixture.BASE + ".")) {
        owned.add(file);
      }
    }
    try (var compiler = new JavaSources(files, output)) {
      compiler.compile();
    }
    var classes =
        new ClassFileImporter()
            .importPath(output)
            .that(
                DescribedPredicate.describe(
                    "owned fixture types",
                    type -> type.getPackageName().startsWith(ArchitectureFixture.BASE + ".")));
    var violations = new ArchitectureChecks(ArchitectureFixture.BASE).inspect(classes);
    try (var compiler = new JavaSources(files, output)) {
      var rules = new SourceRules(ArchitectureFixture.BASE, root, violations);
      compiler.examine(rules, owned);
    }
    return violations;
  }
}
