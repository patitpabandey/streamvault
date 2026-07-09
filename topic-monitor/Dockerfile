# StreamVault Topic Monitor — multi-stage build: Maven build -> JRE 17 slim runtime.
# No secrets baked in; all credentials are injected at runtime via env vars
# sourced from AWS Secrets Manager (see k8s/deployment.yaml).

# ---- Build stage ----
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build

# Leverage Docker layer caching: resolve dependencies before copying source.
COPY pom.xml .
RUN mvn -B -q dependency:go-offline

COPY src ./src
RUN mvn -B -q package -DskipTests

# ---- Runtime stage ----
FROM eclipse-temurin:17-jre-jammy AS runtime

RUN groupadd --gid 1000 streamvault && \
    useradd --uid 1000 --gid streamvault --shell /bin/false --create-home streamvault

WORKDIR /app
COPY --from=build /build/target/topic-monitor.jar /app/topic-monitor.jar

RUN mkdir -p /etc/streamvault/tls && chown -R streamvault:streamvault /app /etc/streamvault
USER streamvault:streamvault

EXPOSE 8080
ENTRYPOINT ["java", "-XX:+UseContainerSupport", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/topic-monitor.jar"]
