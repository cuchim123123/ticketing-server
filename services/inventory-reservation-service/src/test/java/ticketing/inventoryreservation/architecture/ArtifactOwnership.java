package ticketing.inventoryreservation.architecture;

import com.tngtech.archunit.core.domain.JavaClasses;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.jar.JarFile;
import java.util.regex.Pattern;

final class ArtifactOwnership {
  private ArtifactOwnership() {}

  static void inspect(
      String base,
      JavaClasses owned,
      String classpath,
      Set<Path> ownOutputs,
      Set<String> violations)
      throws IOException {
    if (classpath == null || classpath.isBlank()) {
      return;
    }
    var prefix = base.replace('.', '/') + "/";
    for (var element : classpath.split(Pattern.quote(File.pathSeparator))) {
      var path = Path.of(element).toAbsolutePath().normalize();
      if (ownOutputs.contains(path)) {
        continue;
      }
      if (Files.isDirectory(path)) {
        for (var classFile : JavaSources.find(path.resolve(prefix), ".class")) {
          violations.add("A2 service-private class in external classpath directory: " + classFile);
        }
      } else if (path.toString().endsWith(".jar")) {
        try (var jar = new JarFile(path.toFile(), false, JarFile.OPEN_READ, Runtime.version())) {
          jar.versionedStream()
              .filter(
                  entry -> entry.getName().startsWith(prefix) && entry.getName().endsWith(".class"))
              .forEach(
                  entry ->
                      violations.add(
                          "A2 service-private class in external artifact: "
                              + path.getFileName()
                              + " -> "
                              + entry.getName()));
        }
      }
    }
    for (var type : owned) {
      for (var edge : type.getDirectDependenciesFromSelf()) {
        var target = edge.getTargetClass().getBaseComponentType();
        if (target.getPackageName().startsWith(base + ".") && !owned.contain(target.getName())) {
          violations.add(
              "A2 reference to service-private type outside owned output: "
                  + edge.getDescription());
        }
      }
    }
  }
}
