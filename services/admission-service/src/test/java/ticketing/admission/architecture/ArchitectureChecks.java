package ticketing.admission.architecture;

import com.tngtech.archunit.core.domain.AccessTarget;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaModifier;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

final class ArchitectureChecks {
  private static final Set<String> AMBIENT_METHODS =
      Set.of(
          "java.util.UUID.randomUUID",
          "java.lang.Math.random",
          "java.lang.StrictMath.random",
          "java.lang.Class.forName",
          "java.lang.Class.getClassLoader",
          "java.util.random.RandomGenerator.getDefault",
          "java.util.random.RandomGenerator.of",
          "java.lang.Throwable.printStackTrace");
  private static final Set<String> UNBOUNDED_EXECUTOR_METHODS =
      Set.of(
          "java.util.concurrent.Executors.newCachedThreadPool",
          "java.util.concurrent.Executors.newFixedThreadPool",
          "java.util.concurrent.Executors.newSingleThreadExecutor",
          "java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor");
  private static final Set<String> CLOCK_TYPES =
      Set.of("java.time.Clock", "java.time.InstantSource");
  private final String base;
  private final LayerRules layers;

  ArchitectureChecks(String base) {
    this.base = base;
    layers = new LayerRules(base);
  }

  Set<String> inspect(JavaClasses classes) {
    Set<String> violations = new TreeSet<>();
    for (var type : classes) {
      if (type.getPackageName().startsWith("ticketing.contracts.")) {
        continue;
      }
      var role = PackageRole.parse(base, type.getPackageName());
      inspectName(type, role, violations);
      if (role.isInboundPort() && !type.isInterface()) {
        violations.add("A5 inbound port must be an interface: " + type.getName());
      }
      inspectEdges(type, violations);
      if (role.isCore()) {
        inspectAmbientCalls(type, violations);
      }
      inspectUnboundedExecutors(type, violations);
      inspectUntypedProtobufStruct(type, violations);
      inspectProductionTestDoubles(type, violations);
      if (role.layer() == PackageRole.Layer.DOMAIN
          && Set.of("aggregates", "entities", "valueobjects").contains(role.section())) {
        inspectDomainModel(type, role.section().equals("valueobjects"), violations);
      }
      TransportRules.examine(type, role, violations);
      var persistenceModel =
          type.getAnnotations().stream()
              .anyMatch(
                  annotation ->
                      Set.of("jakarta.persistence.Entity", "javax.persistence.Entity")
                          .contains(annotation.getRawType().getName()));
      if (persistenceModel
          && (role.layer() != PackageRole.Layer.INFRASTRUCTURE
              || !role.section().equals("persistence")
              || !type.getSimpleName().endsWith("Entity"))) {
        violations.add("A5 mapped entity placement or suffix: " + type.getName());
      }
    }
    DependencyCycles.examine(classes, violations);
    return violations;
  }

  private static void inspectName(JavaClass type, PackageRole role, Set<String> violations) {
    if (type.isAnonymousClass()) {
      return;
    }
    var name = type.getSimpleName();
    var finding =
        type.isMemberClass() || type.isLocalClass()
            ? NamingRules.invalidMember(role, name)
            : NamingRules.invalid(role, name);
    if (!finding.isEmpty()) {
      violations.add(finding + ": " + type.getName());
    }
  }

  private void inspectEdges(JavaClass type, Set<String> violations) {
    for (var edge : type.getDirectDependenciesFromSelf()) {
      var target = edge.getTargetClass();
      var rule = layers.reject(type.getPackageName(), target.getPackageName(), target.getName());
      if (!rule.isEmpty()) {
        violations.add(rule + " " + edge.getDescription());
      }
    }
  }

  private static void inspectAmbientCalls(JavaClass type, Set<String> violations) {
    Stream.concat(
            type.getMethodCallsFromSelf().stream(), type.getMethodReferencesFromSelf().stream())
        .filter(access -> isAmbient(access.getTarget()))
        .forEach(access -> violations.add("A6 ambient call: " + access.getDescription()));
  }

  private static void inspectUnboundedExecutors(JavaClass type, Set<String> violations) {
    Stream.concat(
            type.getMethodCallsFromSelf().stream(), type.getMethodReferencesFromSelf().stream())
        .filter(
            access ->
                UNBOUNDED_EXECUTOR_METHODS.contains(
                    access.getTarget().getOwner().getName() + "." + access.getTarget().getName()))
        .forEach(access -> violations.add("A6 unbounded executor: " + access.getDescription()));
  }

  private static void inspectUntypedProtobufStruct(JavaClass type, Set<String> violations) {
    for (var edge : type.getDirectDependenciesFromSelf()) {
      if (edge.getTargetClass().getName().equals("com.google.protobuf.Struct")) {
        violations.add("A6 untyped gRPC Struct forbidden: " + edge.getDescription());
      }
    }
  }

  private static boolean isAmbient(AccessTarget.CodeUnitAccessTarget method) {
    var owner = method.getOwner().getName();
    var name = method.getName();
    return AMBIENT_METHODS.contains(owner + "." + name)
        || (owner.equals("java.util.Collections")
            && name.equals("shuffle")
            && method.getRawParameterTypes().size() == 1)
        || (owner.startsWith("java.time.")
            && name.equals("now")
            && method.getRawParameterTypes().stream()
                .noneMatch(parameter -> parameter.getName().equals("java.time.Clock")))
        || (CLOCK_TYPES.contains(owner) && name.startsWith("system"));
  }

  private static void inspectDomainModel(
      JavaClass type, boolean valueObject, Set<String> violations) {
    if (valueObject) {
      type.getFields().stream()
          .filter(field -> !field.getModifiers().contains(JavaModifier.FINAL))
          .forEach(
              field -> violations.add("A5 mutable value object field: " + field.getFullName()));
    }
    type.getMethods().stream()
        .filter(
            method ->
                method.getName().length() > 3
                    && method.getName().startsWith("set")
                    && Character.isUpperCase(method.getName().charAt(3))
                    && method.getModifiers().contains(JavaModifier.PUBLIC)
                    && method.getRawReturnType().getName().equals("void"))
        .forEach(method -> violations.add("A5 public domain setter: " + method.getFullName()));
  }

  private static void inspectProductionTestDoubles(JavaClass type, Set<String> violations) {
    String simple = type.getSimpleName();
    if (simple.startsWith("InMemory")
        || simple.startsWith("InProcess")
        || (simple.startsWith("Local") && simple.endsWith("Gateway"))) {
      violations.add("A6 test double forbidden in production: " + type.getName());
    }
    boolean hasTestProfile =
        type.getMethods().stream()
            .flatMap(m -> m.getAnnotations().stream())
            .anyMatch(
                ann -> {
                  if (!ann.getRawType()
                      .getName()
                      .equals("org.springframework.context.annotation.Profile")) {
                    return false;
                  }
                  Object val = ann.getProperties().get("value");
                  if (val instanceof String[] arr) {
                    for (String p : arr) {
                      if ("test".equals(p)) {
                        return true;
                      }
                    }
                  }
                  return false;
                });
    if (hasTestProfile) {
      violations.add("A6 @Profile(test) bean forbidden in production: " + type.getName());
    }
  }
}
