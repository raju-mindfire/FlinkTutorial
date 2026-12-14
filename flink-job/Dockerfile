# Build context is the project root (needs ../contracts for tests + the shared Lua script).
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY flink-job/pom.xml flink-job/pom.xml
RUN mvn -q -f flink-job/pom.xml dependency:go-offline -B || true
COPY contracts contracts
COPY flink-job/src flink-job/src
RUN mvn -q -f flink-job/pom.xml -B package

FROM flink:2.2.1
# Directory exists in the image owned by flink, so the named volume mounted here
# is initialised with the right owner and checkpoints can be written.
USER root
RUN mkdir -p /flink-data/checkpoints /flink-data/savepoints /opt/flink/usrlib \
 && chown -R flink:flink /flink-data /opt/flink/usrlib
COPY --from=build --chown=flink:flink /build/flink-job/target/propertystream-job.jar /opt/flink/usrlib/propertystream-job.jar
USER flink
