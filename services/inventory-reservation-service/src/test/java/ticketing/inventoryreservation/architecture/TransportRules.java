package ticketing.inventoryreservation.architecture;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaParameterizedType;
import com.tngtech.archunit.core.domain.JavaType;
import java.util.Set;
import java.util.stream.Stream;

final class TransportRules {
  private static final String WEB = "org.springframework.web.bind.annotation.";
  private static final Set<String> HTTP_MAPPING =
      Set.of(
          "RequestMapping",
          "GetMapping",
          "PostMapping",
          "PutMapping",
          "PatchMapping",
          "DeleteMapping");
  private static final Set<String> MESSAGE_MAPPING =
      Set.of(
          "org.springframework.messaging.handler.annotation.MessageMapping",
          "org.springframework.messaging.handler.annotation.SubscribeMapping");
  private static final String KAFKA = "org.springframework.kafka.annotation.KafkaListener";
  private static final Set<String> BODY_CONTAINERS =
      Set.of("java.util.List", "java.util.Set", "java.util.Optional");

  private TransportRules() {}

  static void examine(JavaClass type, PackageRole role, Set<String> violations) {
    var entries = type.getAllMethods().stream().filter(TransportRules::isEntryPoint).toList();
    boolean controller =
        type.getSimpleName().endsWith("Controller")
            || type.isMetaAnnotatedWith("org.springframework.stereotype.Controller");
    if (entries.isEmpty() && !controller) {
      return;
    }
    if (type.getName().contains("$")
        || role.layer() != PackageRole.Layer.PRESENTATION
        || role.sections().size() < 2
        || !type.getSimpleName().endsWith("Controller")) {
      violations.add("A4 controller placement: " + type.getName());
      return;
    }
    if (entries.size() > 1 || (role.section().equals("http") && entries.size() != 1)) {
      violations.add("A4 one entry point per use case and transport: " + type.getName());
    }
    long dispatchTargets = countUseCaseDispatchTargets(type);
    if (dispatchTargets > 1) {
      violations.add("A4 multiple use-case dispatch targets: " + type.getName());
    }
    if (role.section().equals("http") && entries.size() == 1 && dispatchTargets == 0) {
      violations.add("A4 controller must dispatch to its use case: " + type.getName());
    }
    if (role.section().equals("http")) {
      entries.forEach(entry -> examineHttpSignature(type, entry, violations));
    }
  }

  private static long countUseCaseDispatchTargets(JavaClass type) {
    return Stream.concat(
            type.getMethodCallsFromSelf().stream(), type.getMethodReferencesFromSelf().stream())
        .map(access -> access.getTargetOwner())
        .filter(owner -> owner.getPackageName().contains(".application."))
        .filter(
            owner ->
                owner.getSimpleName().endsWith("Handler")
                    || owner.getPackageName().contains(".application.ports.inbound."))
        .map(JavaClass::getName)
        .distinct()
        .limit(2)
        .count();
  }

  private static boolean isEntryPoint(JavaMethod method) {
    return HTTP_MAPPING.stream().anyMatch(name -> method.isMetaAnnotatedWith(WEB + name))
        || MESSAGE_MAPPING.stream().anyMatch(method::isMetaAnnotatedWith)
        || method.isMetaAnnotatedWith(KAFKA);
  }

  private static void examineHttpSignature(
      JavaClass controller, JavaMethod entry, Set<String> issues) {
    var useCase = controller.getSimpleName().replaceFirst("Controller$", "");
    entry.getParameters().stream()
        .filter(
            parameter ->
                parameter.isAnnotatedWith(WEB + "RequestBody")
                    || parameter.isAnnotatedWith(WEB + "RequestPart"))
        .forEach(
            parameter -> {
              if (!isPayload(controller, parameter.getType(), useCase + "Request", false)) {
                issues.add("A5 HTTP request body: " + entry.getFullName());
              }
            });
    var returned = entry.getReturnType();
    if (!isPayload(controller, returned, useCase + "Response", true)) {
      issues.add("A5 HTTP response payload: " + entry.getFullName() + " -> " + returned.getName());
    }
  }

  private static boolean isPayload(
      JavaClass controller, JavaType type, String name, boolean responseRoot) {
    var raw = type.toErasure();
    if (type instanceof JavaClass) {
      return (raw.getPackageName().equals(controller.getPackageName())
              && raw.getSimpleName().equals(name))
          || (responseRoot && Set.of("void", "java.lang.Void").contains(raw.getName()));
    }
    if (!(type instanceof JavaParameterizedType container)
        || container.getActualTypeArguments().size() != 1) {
      return false;
    }
    var element = container.getActualTypeArguments().getFirst();
    if (responseRoot && raw.getName().equals("org.springframework.http.ResponseEntity")) {
      return element.getName().equals("java.lang.Void")
          || isPayload(controller, element, name, false);
    }
    return BODY_CONTAINERS.contains(raw.getName()) && isPayload(controller, element, name, false);
  }
}
