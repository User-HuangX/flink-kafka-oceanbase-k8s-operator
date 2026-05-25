FROM eclipse-temurin:21-jdk AS extract
WORKDIR /app
COPY target/stream-processing-0.0.1-SNAPSHOT.jar app.jar
RUN jar -xf app.jar

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=extract /app/BOOT-INF/classes /app/BOOT-INF/classes
COPY --from=extract /app/BOOT-INF/lib /app/BOOT-INF/lib
COPY --from=extract /app/META-INF /app/META-INF
ENTRYPOINT ["java", "-cp", "/app/BOOT-INF/classes:/app/BOOT-INF/lib/*", "top.hxdbk.operator.processing.StreamProcessingApplication"]
