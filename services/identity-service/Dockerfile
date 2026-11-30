FROM eclipse-temurin:21.0.13_11-jdk-jammy AS builder
WORKDIR /workspace
COPY mvnw pom.xml .java-version ./
COPY .mvn .mvn
COPY build-support build-support
COPY src src
RUN chmod +x mvnw && ./mvnw -B -ntp -DskipTests clean package

FROM eclipse-temurin:21.0.13_11-jre-jammy AS runtime
RUN groupadd --system app && useradd --system --gid app app
WORKDIR /app
COPY --from=builder /workspace/target/identity-service-*.jar /app/service.jar
USER app
EXPOSE 8082 9082
ENTRYPOINT ["java", "-XX:+UseContainerSupport", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/service.jar"]
