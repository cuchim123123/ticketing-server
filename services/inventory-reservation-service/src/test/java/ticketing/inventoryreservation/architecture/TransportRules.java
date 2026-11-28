package ticketing.inventoryreservation.architecture;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaMethod;
import java.util.Set;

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
    if (role.section().equals("http")) {
      entries.forEach(entry -> examineHttpSignature(type, entry, violations));
    }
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
              if (parameter.getType().getAllInvolvedRawTypes().stream()
                  .noneMatch(raw -> matches(controller, raw, useCase + "Request"))) {
                issues.add("A5 HTTP request body: " + entry.getFullName());
              }
            });
    var returned = entry.getReturnType().getAllInvolvedRawTypes();
    for (var raw : returned) {
      if (!isResponseWrapper(raw) && !matches(controller, raw, useCase + "Response")) {
        issues.add("A5 HTTP response payload: " + entry.getFullName() + " -> " + raw.getName());
      }
    }
  }

  private static boolean matches(JavaClass controller, JavaClass raw, String name) {
    return raw.getPackageName().equals(controller.getPackageName())
        && raw.getSimpleName().equals(name);
  }

  private static boolean isResponseWrapper(JavaClass raw) {
    return Set.of(
            "void",
            "java.lang.Void",
            "org.springframework.http.ResponseEntity",
            "java.util.List",
            "java.util.Set",
            "java.util.Optional")
        .contains(raw.getName());
  }
}
