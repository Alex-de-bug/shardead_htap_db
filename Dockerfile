FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build

COPY pom.xml ./
RUN mvn -q -B -DskipTests dependency:go-offline

COPY src ./src
RUN mvn -q -B -DskipTests package

FROM eclipse-temurin:17-jre

WORKDIR /app
COPY --from=build /build/target/classes /app/classes

RUN mkdir -p /data && chown -R 10001:10001 /data
USER 10001:10001

# 8080 — REST API, 5005 — JDWP debug (включается через JAVA_OPTS)
EXPOSE 8080 5005

ENTRYPOINT ["/bin/sh", "-c", "exec java ${JAVA_OPTS} -cp /app/classes com.example.dbapp.Main ${DATA_DIR:-/data} ${PORT:-8080}"]
