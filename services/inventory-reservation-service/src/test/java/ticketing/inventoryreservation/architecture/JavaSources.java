package ticketing.inventoryreservation.architecture;

import com.sun.source.util.JavacTask;
import com.sun.source.util.Trees;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;

final class JavaSources implements AutoCloseable {
  private final DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
  private final StandardJavaFileManager files;
  private final JavacTask task;

  JavaSources(List<Path> sources, Path output) {
    var compiler = ToolProvider.getSystemJavaCompiler();
    files =
        compiler.getStandardFileManager(
            diagnostics, Locale.ROOT, java.nio.charset.StandardCharsets.UTF_8);
    task =
        (JavacTask)
            compiler.getTask(
                null,
                files,
                diagnostics,
                List.of("--release", "21", "-proc:none", "-d", output.toString()),
                null,
                files.getJavaFileObjectsFromPaths(sources));
  }

  void examine(SourceRules rules, List<Path> owned) throws IOException {
    var units = task.parse();
    task.analyze();
    requireValidSources();
    var trees = Trees.instance(task);
    for (var unit : units) {
      if (owned.contains(Path.of(unit.getSourceFile().toUri()))) {
        rules.examine(unit, trees);
      }
    }
  }

  void compile() {
    if (!task.call()) {
      requireValidSources();
      throw new AssertionError("Fixture compilation failed without a diagnostic");
    }
  }

  private void requireValidSources() {
    var errors =
        diagnostics.getDiagnostics().stream()
            .filter(diagnostic -> diagnostic.getKind() == Diagnostic.Kind.ERROR)
            .toList();
    if (!errors.isEmpty()) {
      throw new AssertionError("Java analysis could not resolve sources: " + errors);
    }
  }

  static List<Path> find(Path root, String suffix) throws IOException {
    if (Files.notExists(root)) {
      return List.of();
    }
    try (var paths = Files.walk(root)) {
      return paths
          .filter(path -> Files.isRegularFile(path) && path.toString().endsWith(suffix))
          .sorted()
          .toList();
    }
  }

  @Override
  public void close() throws IOException {
    files.close();
  }
}
