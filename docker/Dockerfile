# ============================================================
#  Jio Streaming Data Quality Validator — Dockerfile
#  Reliance Jio Platforms Limited
#
#  Multi-stage build:
#   Stage 1 (builder): Compile the Java code with Maven
#   Stage 2 (runtime): Run the compiled app in a slim JRE image
#
#  This approach gives us a small, secure final image.
# ============================================================

# ── Stage 1: Build ────────────────────────────────────────────────────────────
FROM maven:3.9.9-eclipse-temurin-17 AS builder

LABEL maintainer="Reliance Jio Platforms Limited"
LABEL description="Jio Streaming Data Quality Validator"
LABEL version="1.0.0"

WORKDIR /build

# Copy pom.xml first — Docker will cache dependency downloads
# so re-builds are much faster if only source code changes
COPY pom.xml .
RUN mvn dependency:go-offline -B --quiet

# Copy source code and build the JAR
COPY src ./src
RUN mvn clean package -DskipTests -B --quiet

# ── Stage 2: Runtime ──────────────────────────────────────────────────────────
FROM eclipse-temurin:17-jre

LABEL maintainer="Reliance Jio Platforms Limited"

WORKDIR /app

# Create a non-root user for security (never run as root in production!)
RUN groupadd -r jio && useradd -r -g jio jio
USER jio

# Copy the built JAR from Stage 1
COPY --from=builder /build/target/streaming-validator-1.0.0.jar app.jar

# Expose the application HTTP port
EXPOSE 8080

# Health check — Docker will monitor this
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
  CMD wget --quiet --tries=1 --spider http://localhost:8080/api/v1/health || exit 1

# Start the application with optimized JVM flags for containers
ENTRYPOINT ["java", \
  "-XX:+UseContainerSupport", \
  "-XX:MaxRAMPercentage=75.0", \
  "-XX:+UseG1GC", \
  "-Djava.security.egd=file:/dev/./urandom", \
  "-jar", "app.jar"]
