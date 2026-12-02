# ADR-0025: Exclude Generated Artifacts from Docker Context

- **Context:** The clean-clone build created Gradle outputs before Docker Compose
  built the server image. With no `.dockerignore`, Docker transferred a
  399.44 MB context containing generated build/cache files and historical
  results. The first Compose startup completed in 1 minute 48 seconds, close to
  the two-minute target.
- **Choice:** Exclude VCS data, local Gradle caches, module build outputs,
  `node_modules`, dashboard build/test outputs, result archives, and local JVM
  crash logs from the Docker build context. Keep project source and build
  manifests available to the Dockerfile.
- **Consequences:** Docker builds no longer depend on ignored local artifacts
  and send a smaller context after host builds. Validate by rebuilding from the
  clean-clone quick start and recording the resulting context and startup time.
