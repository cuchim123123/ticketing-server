package ticketing.inventoryreservation.architecture;

record ArchitectureFixture(String packageName, String fileName, String source) {
  static final String BASE = "fixture.service";

  static ArchitectureFixture feature(String path, String name, String source) {
    return new ArchitectureFixture(BASE + ".modules." + path, name, source);
  }

  String contents() {
    return "package " + packageName + ";\n" + source;
  }
}
