# Build the simulator jar from the multi-module project (context is the repo root).
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /workspace
COPY pom.xml .
COPY app/pom.xml app/pom.xml
COPY simulator/pom.xml simulator/pom.xml
COPY simulator/src simulator/src
RUN mvn -B -pl simulator -am -DskipTests clean package

FROM eclipse-temurin:21-jre
WORKDIR /opt/app
COPY --from=build /workspace/simulator/target/event-streaming-simulator-*.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
