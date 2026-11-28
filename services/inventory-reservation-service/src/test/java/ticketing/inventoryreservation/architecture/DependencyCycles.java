package ticketing.inventoryreservation.architecture;

import com.tngtech.archunit.core.domain.JavaClass;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

final class DependencyCycles {
  private DependencyCycles() {}

  static void examine(Iterable<JavaClass> classes, Set<String> violations) {
    Map<String, Set<String>> graph = new TreeMap<>();
    for (var type : classes) {
      graph.computeIfAbsent(topLevel(type), key -> new TreeSet<>());
    }
    for (var type : classes) {
      var origin = topLevel(type);
      for (var edge : type.getDirectDependenciesFromSelf()) {
        var target = topLevel(edge.getTargetClass());
        if (graph.containsKey(target) && !origin.equals(target)) {
          graph.get(origin).add(target);
        }
      }
    }
    Set<String> visited = new HashSet<>();
    Set<String> active = new HashSet<>();
    Deque<String> path = new ArrayDeque<>();
    for (var type : graph.keySet()) {
      visit(type, graph, visited, active, path, violations);
    }
  }

  private static void visit(
      String node,
      Map<String, Set<String>> graph,
      Set<String> visited,
      Set<String> active,
      Deque<String> path,
      Set<String> violations) {
    if (active.contains(node)) {
      violations.add("A3 dependency cycle: " + String.join(" -> ", path) + " -> " + node);
      return;
    }
    if (!visited.add(node)) {
      return;
    }
    path.addLast(node);
    active.add(node);
    for (var edge : graph.get(node)) {
      visit(edge, graph, visited, active, path, violations);
    }
    active.remove(node);
    path.removeLast();
  }

  private static String topLevel(JavaClass type) {
    return type.getName().split("\\$", 2)[0];
  }
}
