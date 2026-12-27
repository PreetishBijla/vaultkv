# Build stage: this image already contains Gradle and JDK 25
FROM gradle:9.3.0-jdk25-noble AS build
WORKDIR /src
COPY . .
RUN gradle installDist --no-daemon

# Run stage: only a Java runtime and the jars
FROM eclipse-temurin:25-jre
WORKDIR /app
COPY --from=build /src/build/install/vaultkv/lib ./lib
RUN useradd --system vaultkv && mkdir /data && chown vaultkv /data
USER vaultkv
ENV VAULTKV_BIND=0.0.0.0
# Exec form, so Java receives the stop signal and runs its shutdown hook
ENTRYPOINT ["java", "-cp", "lib/*", "io.vaultkv.server.VaultServer"]