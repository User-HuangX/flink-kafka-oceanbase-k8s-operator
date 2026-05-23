FROM eclipse-temurin:21-jre
WORKDIR /app
COPY target/tcp-ingress-0.0.1-SNAPSHOT.jar app.jar
EXPOSE 8081 9000
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
