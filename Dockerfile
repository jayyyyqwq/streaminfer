# syntax=docker/dockerfile:1
FROM maven:3.10.0-eclipse-temurin-27 AS build
WORKDIR /src
COPY pom.xml ./
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B -DskipTests package

FROM eclipse-temurin:21-jre
RUN useradd -u 10001 app
COPY --from=build /src/target/streaminfer.jar /app/streaminfer.jar
USER app
ENTRYPOINT ["java", "-jar", "/app/streaminfer.jar"]
