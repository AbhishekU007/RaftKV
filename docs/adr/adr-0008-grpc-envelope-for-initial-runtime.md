# ADR-0008: gRPC Envelope for Initial Runtime

- **Context:** Phase 3 needs real gRPC transport and client endpoints while keeping the implementation buildable without generated-code tooling.
- **Choice:** Use unary gRPC methods carrying bounded project-internal binary envelopes for Raft and client messages.
- **Consequences:** This is real gRPC but not a generated Protocol Buffers compatibility contract. The wire format is internal and has no authentication/TLS; replace it with a versioned public schema before external use.
