FROM gradle:8.10.2-jdk17 AS build
WORKDIR /workspace
ENV GRADLE_OPTS="-Xms32m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:ActiveProcessorCount=2 -Xss256k -XX:+UseSerialGC"
COPY . .
RUN gradle :server:installDist --no-daemon --max-workers=1 \
    "-Dorg.gradle.jvmargs=-Xms32m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:ActiveProcessorCount=2 -Xss256k -XX:+UseSerialGC"

FROM eclipse-temurin:17-jre
RUN apt-get update \
    && apt-get install -y --no-install-recommends iproute2 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/raftkv
COPY --from=build /workspace/server/build/install/server/ ./
ENTRYPOINT ["/bin/sh", "-c", "if [ \"$RAFTKV_ENABLE_ADMIN\" = true ]; then exec /opt/raftkv/bin/server --enable-admin; fi; exec /opt/raftkv/bin/server"]
