package ticketing.inventoryreservation.architecture;

import java.util.Set;

final class LayerRules {
  private static final String RANDOM_INPUT = "java.util.random.RandomGenerator";
  private static final Set<String> PURE_JAVA_PACKAGES =
      Set.of(
          "java.lang",
          "java.lang.annotation",
          "java.math",
          "java.time",
          "java.time.temporal",
          "java.util",
          "java.util.function",
          "java.util.regex",
          "java.util.stream");
  private static final Set<String> AMBIENT_TYPES =
      Set.of(
          "java.lang.ClassLoader",
          "java.lang.Process",
          "java.lang.ProcessBuilder",
          "java.lang.Runtime",
          "java.lang.System",
          "java.lang.Thread",
          "java.lang.ThreadLocal",
          "java.lang.InheritableThreadLocal",
          "java.lang.StackWalker",
          "java.lang.Module",
          "java.lang.SecurityManager",
          "java.util.Random",
          "java.util.Timer",
          "java.util.TimerTask",
          "java.util.ServiceLoader",
          "java.util.Scanner",
          "java.util.Formatter",
          "java.util.ResourceBundle",
          "java.util.Calendar",
          "java.util.Date",
          "java.util.TimeZone");
  private final String base;

  LayerRules(String base) {
    this.base = base;
  }

  String reject(String sourcePackage, String targetPackage, String targetType) {
    var source = PackageRole.parse(base, sourcePackage);
    if (source.layer() == PackageRole.Layer.UNKNOWN) {
      return "";
    }
    if (targetPackage.equals(base) || targetPackage.startsWith(base + ".")) {
      return projectEdge(source, PackageRole.parse(base, targetPackage));
    }
    if (source.isCore()
        && ((!PURE_JAVA_PACKAGES.contains(targetPackage) && !RANDOM_INPUT.equals(targetType))
            || AMBIENT_TYPES.contains(targetType))) {
      return "A1";
    }
    if (source.layer() == PackageRole.Layer.PRESENTATION
        && !allowedTransport(targetPackage, targetType)) {
      return "A4";
    }
    return "";
  }

  private static boolean allowedTransport(String pkg, String type) {
    return PURE_JAVA_PACKAGES.contains(pkg)
        || pkg.equals("java.net")
        || pkg.equals("jakarta.validation")
        || pkg.startsWith("jakarta.validation.")
        || pkg.equals("org.springframework.http")
        || pkg.startsWith("org.springframework.http.")
        || pkg.equals("org.springframework.web.bind.annotation")
        || pkg.equals("org.springframework.messaging.handler.annotation")
        || pkg.equals("org.springframework.kafka.annotation")
        || type.equals("java.security.Principal")
        || pkg.equals("org.springframework.security.core")
        || pkg.equals("org.springframework.security.core.annotation");
  }

  private static String projectEdge(PackageRole source, PackageRole target) {
    if (target.layer() == PackageRole.Layer.UNKNOWN) {
      return "A3";
    }
    if (target.layer() == PackageRole.Layer.SHARED) {
      return "";
    }
    if (source.layer() == PackageRole.Layer.SHARED) {
      return "A2";
    }
    if (source.layer() == PackageRole.Layer.COMPOSITION && source.feature().isEmpty()) {
      return "";
    }
    if (!source.feature().equals(target.feature())) {
      return "A3";
    }
    return switch (source.layer()) {
      case DOMAIN -> target.layer() == PackageRole.Layer.DOMAIN ? "" : "A1";
      case APPLICATION ->
          target.layer() == PackageRole.Layer.APPLICATION
                  || target.layer() == PackageRole.Layer.DOMAIN
              ? ""
              : "A1";
      case PRESENTATION ->
          (target.layer() == PackageRole.Layer.PRESENTATION && sameTransportUseCase(source, target))
                  || (target.layer() == PackageRole.Layer.APPLICATION
                      && (Set.of("models", "exceptions").contains(target.section())
                          || isMatchingEntryPoint(source, target)))
              ? ""
              : "A4";
      case INFRASTRUCTURE ->
          Set.of(
                      PackageRole.Layer.DOMAIN,
                      PackageRole.Layer.APPLICATION,
                      PackageRole.Layer.INFRASTRUCTURE)
                  .contains(target.layer())
              ? ""
              : "A3";
      default -> "";
    };
  }

  private static boolean isMatchingEntryPoint(PackageRole source, PackageRole target) {
    if (source.sections().size() < 2) {
      return false;
    }
    var sections = target.sections();
    var useCase = source.sections().get(1);
    return sections.equals(java.util.List.of("commands", useCase))
        || sections.equals(java.util.List.of("queries", useCase))
        || sections.equals(java.util.List.of("ports", "inbound", useCase));
  }

  private static boolean sameTransportUseCase(PackageRole source, PackageRole target) {
    return source.sections().size() >= 2
        && target.sections().size() >= 2
        && source.sections().subList(0, 2).equals(target.sections().subList(0, 2));
  }
}
