FROM maven:3.9-eclipse-temurin-17-alpine AS build
WORKDIR /app
# 先複製 pom.xml 讓 Maven 快取依賴 layer，程式碼變動時不需重新下載
COPY pom.xml .
RUN mvn dependency:go-offline -B
COPY src ./src
RUN mvn package -DskipTests -B

FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY --from=build /app/target/*.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
