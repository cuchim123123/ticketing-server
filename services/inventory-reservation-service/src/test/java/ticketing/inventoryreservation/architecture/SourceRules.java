package ticketing.inventoryreservation.architecture;

import com.sun.source.tree.AnnotationTree;
import com.sun.source.tree.CompilationUnitTree;
import com.sun.source.tree.ImportTree;
import com.sun.source.tree.LiteralTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.SynchronizedTree;
import com.sun.source.util.TreePath;
import com.sun.source.util.TreePathScanner;
import com.sun.source.util.Trees;
import java.nio.file.Path;
import java.util.Set;
import java.util.regex.Pattern;
import javax.lang.model.element.Element;
import javax.lang.model.element.PackageElement;
import javax.lang.model.element.TypeElement;

final class SourceRules {
  private static final Pattern SQL =
      Pattern.compile(
          "(?is)^\\s*(select\\s+.+\\s+from|insert\\s+into|update\\s+.+\\s+set|delete\\s+from|"
              + "(?:create|alter|drop)\\s+(?:table|index|schema))\\b.*");

  private static final int MAX_PRODUCTION_FILE_LINES = 450;
  private static final Set<String> DISTRIBUTED_NO_SYNC_SECTIONS =
      Set.of("dynamodb", "redis", "publisher", "ownership");
  private final String base;
  private final Path root;
  private final Set<String> violations;

  SourceRules(String base, Path root, Set<String> violations) {
    this.base = base;
    this.root = root;
    this.violations = violations;
  }

  void examine(CompilationUnitTree unit, Trees trees) {
    var pkg = unit.getPackageName() == null ? "" : unit.getPackageName().toString();
    var file = Path.of(unit.getSourceFile().toUri());
    var expected = root.resolve(pkg.replace('.', '/')).resolve(file.getFileName());
    if (!expected.equals(file)
        || PackageRole.parse(base, pkg).layer() == PackageRole.Layer.UNKNOWN) {
      violations.add("A3 source path or unclassified package: " + root.relativize(file));
    }
    try {
      long lineCount = java.nio.file.Files.lines(file).count();
      if (lineCount > MAX_PRODUCTION_FILE_LINES) {
        violations.add(
            "A7 god file exceeds "
                + MAX_PRODUCTION_FILE_LINES
                + " lines ("
                + lineCount
                + "): "
                + root.relativize(file));
      }
    } catch (java.io.IOException ex) {
      violations.add("A7 unreadable source file: " + root.relativize(file));
    }
    var scanner = new SourceScanner(base, pkg, file.getFileName().toString(), trees, violations);
    scanner.scan(unit, null);
  }

  private static final class SourceScanner extends TreePathScanner<Void, Void> {
    private final String pkg;
    private final String file;
    private final Trees trees;
    private final Set<String> violations;
    private final LayerRules layers;
    private final boolean core;
    private final boolean distributedAdapter;

    SourceScanner(String base, String pkg, String file, Trees trees, Set<String> violations) {
      this.pkg = pkg;
      this.file = file;
      this.trees = trees;
      this.violations = violations;
      layers = new LayerRules(base);
      var role = PackageRole.parse(base, pkg);
      core = role.isCore();
      distributedAdapter =
          role.layer() == PackageRole.Layer.INFRASTRUCTURE
              && DISTRIBUTED_NO_SYNC_SECTIONS.contains(role.section());
    }

    @Override
    public Void visitImport(ImportTree node, Void unused) {
      checkReference(
          trees.getElement(new TreePath(getCurrentPath(), node.getQualifiedIdentifier())));
      return super.visitImport(node, unused);
    }

    @Override
    public Void visitMemberSelect(MemberSelectTree node, Void unused) {
      checkReference(trees.getElement(getCurrentPath()));
      return super.visitMemberSelect(node, unused);
    }

    @Override
    public Void visitAnnotation(AnnotationTree node, Void unused) {
      var name = node.getAnnotationType().toString();
      if (name.equals("SuppressWarnings")
          || name.equals("java.lang.SuppressWarnings")
          || name.equals("SuppressFBWarnings")
          || name.equals("edu.umd.cs.findbugs.annotations.SuppressFBWarnings")) {
        violations.add("A6 suppression in " + file);
      }
      return super.visitAnnotation(node, unused);
    }

    @Override
    public Void visitLiteral(LiteralTree node, Void unused) {
      if (core && node.getValue() instanceof String text && SQL.matcher(text).matches()) {
        violations.add("A6 SQL literal in " + file);
      }
      return super.visitLiteral(node, unused);
    }

    @Override
    public Void visitSynchronized(SynchronizedTree node, Void unused) {
      if (distributedAdapter) {
        violations.add("A7 synchronized block in distributed adapter " + file);
      }
      return super.visitSynchronized(node, unused);
    }

    private void checkReference(Element referenced) {
      var current = referenced;
      while (current != null && !(current instanceof TypeElement)) {
        current = current instanceof PackageElement ? null : current.getEnclosingElement();
      }
      if (current instanceof TypeElement owner) {
        Element parent = owner.getEnclosingElement();
        while (parent != null && !(parent instanceof PackageElement)) {
          parent = parent.getEnclosingElement();
        }
        if (parent instanceof PackageElement target) {
          var type = owner.getQualifiedName().toString();
          var rule = layers.reject(pkg, target.getQualifiedName().toString(), type);
          if (!rule.isEmpty()) {
            violations.add(rule + " source " + file + " -> " + type);
          }
        }
      }
    }
  }
}
