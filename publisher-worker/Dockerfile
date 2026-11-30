# Build first: ./gradlew :publisher-worker:installDist
FROM eclipse-temurin:21-jre
COPY build/install/publisher-worker /app
# Only needs outbound JDBC and Kafka connections: run unprivileged.
USER 10001
ENTRYPOINT ["/app/bin/publisher-worker"]
