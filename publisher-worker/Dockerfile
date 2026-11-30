# Build first: ./gradlew :publisher-worker:installDist
FROM eclipse-temurin:21-jre
COPY build/install/publisher-worker /app
ENTRYPOINT ["/app/bin/publisher-worker"]
