#
# Multi-stage build: Maven build (Java 17) -> slim JRE 17 runtime.
# No secrets are baked into the image — Snowflake JDBC credentials, Kafka
# mTLS material, and the SNS alert topic ARN are all injected at pod startup
# via the Secrets Store CSI driver / env vars (see preprocessor/k8s/*.yaml).

# ---- Build stage ----
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q clean package -DskipTests

# ---- Runtime stage ----
FROM eclipse-temurin:17-jre-jammy
RUN useradd --uid 1000 --create-home --shell /bin/bash streamvault
WORKDIR /app
COPY --from=build /build/target/preprocessor.jar /app/preprocessor.jar

USER streamvault

# mTLS truststore/keystore material is mounted at runtime (Secrets Store CSI
# driver) at /var/run/secrets/streamvault/kafka — not baked into the image.
ENV JAVA_TOOL_OPTIONS="-XX:+UseContainerSupport -XX:MaxRAMPercentage=75.0"

EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/preprocessor.jar"]
