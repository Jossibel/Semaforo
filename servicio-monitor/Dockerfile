FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
RUN mvn -q dependency:go-offline
COPY src ./src
RUN mvn -q package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app/target/servicio-monitor-0.1.0.jar app.jar
EXPOSE 8080
# sun.net.inetaddr.ttl y http.keepAlive: si un nodo se reinicia y Docker le da otra IP,
# el monitor vuelve a buscar su dirección en vez de seguir usando la vieja
ENTRYPOINT ["java", "-Dstdout.encoding=UTF-8", "-Dsun.net.inetaddr.ttl=5", "-Dhttp.keepAlive=false", "-jar", "app.jar"]
