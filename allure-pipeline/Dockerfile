# Stage 1 — Build
FROM maven:3.9-eclipse-temurin-17 AS builder
WORKDIR /build
COPY pom.xml .
RUN mvn dependency:go-offline -q
COPY src ./src
RUN mvn package -q -DskipTests

# Stage 2 — Runtime
FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY --from=builder /build/target/erp-pipeline-1.0.0.jar app.jar

# Create output directory
RUN mkdir -p /app/output /app/data

ENTRYPOINT ["java", "-jar", "app.jar"]
