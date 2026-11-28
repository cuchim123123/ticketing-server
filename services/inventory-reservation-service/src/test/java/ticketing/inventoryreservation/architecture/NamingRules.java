package ticketing.inventoryreservation.architecture;

import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

final class NamingRules {
  private static final Pattern DOMAIN_ROLE_SUFFIX =
      Pattern.compile("(?:.+(?:AggregateRoot|Aggregate|Entity|ValueObject)|.*VO)$");
  private static final Set<String> MODEL_PACKAGES =
      Set.of("aggregates", "entities", "valueobjects");
  private static final Set<String> CATCH_ALL =
      Set.of(
          "Common", "Util", "Utils", "Helper", "Helpers", "Manager", "Service", "Types", "Index");

  private NamingRules() {}

  static String invalid(PackageRole role, String name) {
    if (role.layer() == PackageRole.Layer.UNKNOWN) {
      return "A3 unclassified package";
    }
    if (CATCH_ALL.contains(name)) {
      return "A5 catch-all type";
    }
    if (name.endsWith("Entity")
        && !(role.layer() == PackageRole.Layer.INFRASTRUCTURE
            && role.section().equals("persistence"))) {
      return "A5 persistence-only Entity suffix";
    }
    if (role.layer() == PackageRole.Layer.DOMAIN) {
      return invalidDomain(role, name);
    }
    if (role.layer() == PackageRole.Layer.APPLICATION) {
      return invalidApplication(role, name);
    }
    if (role.layer() == PackageRole.Layer.PRESENTATION) {
      return invalidPresentation(role, name);
    }
    return "";
  }

  static String invalidMember(PackageRole role, String name) {
    if (role.layer() == PackageRole.Layer.DOMAIN) {
      return invalidDomain(role, name);
    }
    if (role.layer() == PackageRole.Layer.APPLICATION
        && name.matches(".+(Command|Query|Handler|Result|UseCase)")) {
      return "A5 application role requires its own file";
    }
    return name.endsWith("Entity") ? invalid(role, name) : "";
  }

  private static String invalidDomain(PackageRole role, String name) {
    if (!MODEL_PACKAGES.contains(role.section())
        && !Set.of("events", "policies", "exceptions", "services").contains(role.section())) {
      return "A5 domain role package";
    }
    if (MODEL_PACKAGES.contains(role.section()) && DOMAIN_ROLE_SUFFIX.matcher(name).matches()) {
      return "A5 artificial domain suffix";
    }
    return "";
  }

  private static String invalidApplication(PackageRole role, String name) {
    if (!Set.of("commands", "queries", "ports", "models", "exceptions").contains(role.section())) {
      return "A5 application role package";
    }
    if (Set.of("commands", "queries").contains(role.section())) {
      var suffixes =
          role.section().equals("commands")
              ? List.of("Command", "Handler", "Result")
              : List.of("Query", "Handler", "Result");
      if (role.sections().size() != 2 || !matchesUseCase(role, name, suffixes)) {
        return "A5 application use-case name or package";
      }
    }
    if (role.isInboundPort()
        && (role.sections().size() != 3
            || !name.endsWith("UseCase")
            || !name.equalsIgnoreCase(role.sections().get(2) + "UseCase"))) {
      return "A5 inbound port name or package";
    }
    return "";
  }

  private static String invalidPresentation(PackageRole role, String name) {
    if (role.sections().size() < 2) {
      return "A5 transport/use-case package";
    }
    if (name.endsWith("Controller")
        && (role.sections().size() != 2 || !matchesUseCase(role, name, List.of("Controller")))) {
      return "A5 controller use-case name";
    }
    if (role.section().equals("http")) {
      if (name.endsWith("RequestDto") || name.endsWith("ResponseDto")) {
        return "A5 HTTP DTO suffix";
      }
      if ((name.endsWith("Request") || name.endsWith("Response"))
          && !matchesUseCase(role, name, List.of("Request", "Response"))) {
        return "A5 HTTP DTO use-case name";
      }
    }
    return "";
  }

  private static boolean matchesUseCase(PackageRole role, String name, List<String> suffixes) {
    return suffixes.stream()
        .anyMatch(
            suffix ->
                name.endsWith(suffix)
                    && name.substring(0, name.length() - suffix.length())
                        .equalsIgnoreCase(role.sections().get(1)));
  }
}
