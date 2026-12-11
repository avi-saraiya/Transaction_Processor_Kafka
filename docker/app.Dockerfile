# One image definition for all three Spring Boot apps. The executable jar is built on the host first:
#   mvn package -DskipTests   then   docker compose up -d --build
FROM eclipse-temurin:21.0.13.1_2-jre-alpine

# Run as an unprivileged user, not root.
RUN addgroup -S app && adduser -S app -G app
WORKDIR /app

ARG JAR_FILE
COPY ${JAR_FILE} app.jar
USER app

# Size the heap from the container's memory limit, not the host's RAM.
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
