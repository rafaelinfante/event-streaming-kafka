# Build the service jar from the multi-module project (context is the repo root).
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /workspace
COPY pom.xml .
COPY app/pom.xml app/pom.xml
COPY simulator/pom.xml simulator/pom.xml
COPY app/src app/src
RUN mvn -B -pl app -am -DskipTests clean package

FROM eclipse-temurin:21-jre
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/app
COPY --from=build /workspace/app/target/event-streaming-app-*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
