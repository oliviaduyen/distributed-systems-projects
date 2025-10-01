# Use OpenJDK 11 as base image
FROM openjdk:11

# Set working directory
WORKDIR /app

# Copy only necessary Gradle files first (for better caching)
COPY gradlew gradlew.bat /app/
COPY gradle /app/gradle
COPY build.gradle settings.gradle /app/
COPY src /app/src
COPY src/main/proto /app/proto

# Give execution permissions to Gradle Wrapper
RUN chmod +x /app/gradlew

# Build the Fat JAR using Shadow plugin
RUN ./gradlew shadowJar --no-daemon --refresh-dependencies

# Copy built JAR (make sure it's built in the previous step)
COPY build/libs/DsAssignment-1.0-SNAPSHOT.jar /app/DsAssignment.jar



# Default command (can be overridden in docker-compose)
CMD ["java", "-jar", "/app/DsAssignment.jar"]
