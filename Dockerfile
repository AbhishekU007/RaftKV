FROM gradle:8.10.2-jdk17 AS build
WORKDIR /workspace
COPY . .
RUN gradle :server:installDist --no-daemon

FROM eclipse-temurin:17-jre
WORKDIR /opt/raftkv
COPY --from=build /workspace/server/build/install/server/ ./
ENTRYPOINT ["/bin/sh", "-c", "if [ \"$RAFTKV_ENABLE_ADMIN\" = true ]; then exec /opt/raftkv/bin/server --enable-admin; fi; exec /opt/raftkv/bin/server"]
