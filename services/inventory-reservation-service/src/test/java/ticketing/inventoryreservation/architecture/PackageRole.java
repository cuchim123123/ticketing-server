package ticketing.inventoryreservation.architecture;

import java.util.List;

record PackageRole(String feature, Layer layer, List<String> sections) {
  enum Layer {
    DOMAIN,
    APPLICATION,
    PRESENTATION,
    INFRASTRUCTURE,
    COMPOSITION,
    SHARED,
    UNKNOWN
  }

  static PackageRole parse(String base, String packageName) {
    if (!packageName.startsWith(base + ".")) {
      return new PackageRole("", Layer.UNKNOWN, List.of());
    }
    var parts = List.of(packageName.substring(base.length() + 1).split("\\."));
    if (parts.getFirst().equals("modules") && parts.size() >= 3) {
      var layer =
          switch (parts.get(2)) {
            case "domain" -> Layer.DOMAIN;
            case "application" -> Layer.APPLICATION;
            case "presentation" -> Layer.PRESENTATION;
            case "infrastructure" -> Layer.INFRASTRUCTURE;
            case "composition" -> Layer.COMPOSITION;
            default -> Layer.UNKNOWN;
          };
      return new PackageRole(parts.get(1), layer, parts.subList(3, parts.size()));
    }
    var layer =
        switch (parts.getFirst()) {
          case "bootstrap", "configuration" -> Layer.COMPOSITION;
          case "sharedkernel" -> Layer.SHARED;
          default -> Layer.UNKNOWN;
        };
    return new PackageRole("", layer, parts.subList(1, parts.size()));
  }

  String section() {
    return sections.isEmpty() ? "" : sections.getFirst();
  }

  boolean isCore() {
    return layer == Layer.DOMAIN || layer == Layer.APPLICATION || layer == Layer.SHARED;
  }

  boolean isInboundPort() {
    return layer == Layer.APPLICATION
        && sections.size() >= 2
        && sections.subList(0, 2).equals(List.of("ports", "inbound"));
  }
}
