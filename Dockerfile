# Этап 1: Сборка проекта с помощью Maven
FROM maven:3.9.9-eclipse-temurin-23 AS builder
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn clean package -DskipTests

# Этап 2: Финальный легкий образ для запуска
FROM eclipse-temurin:23-jre-alpine
WORKDIR /app
# Копируем собранный jar-файл из первого этапа
COPY --from=builder /app/target/*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
