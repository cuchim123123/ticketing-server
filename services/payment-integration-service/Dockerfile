FROM eclipse-temurin:21.0.13.1_2-jre-alpine
WORKDIR /app
RUN addgroup -S ticketing && adduser -S ticketing -G ticketing
COPY target/payment-integration-service-0.1.0.jar /app/service.jar
USER ticketing
EXPOSE 8085 9085
ENTRYPOINT ["java", "-XX:+UseZGC", "-XX:+ZGenerational", "-jar", "/app/service.jar"]
