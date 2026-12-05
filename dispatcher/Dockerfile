FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src src
RUN mvn -q -B package

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /build/target/dispatcher-*.jar app.jar
CMD ["java", "-cp", "app.jar", "ru.redmopag.dispatcher.Dispatcher"]
