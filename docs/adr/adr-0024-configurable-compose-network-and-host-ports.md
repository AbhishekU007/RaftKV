# ADR-0024: Configurable Compose Network and Host Ports

- **Context:** The checked-in three-node Compose topology used a fixed
  `172.30.0.0/24` subnet and fixed peer addresses. A separate local RaftKV
  project already occupied that subnet, and default host ports could also
  collide during clean-clone verification.
- **Choice:** Keep the existing defaults, but allow Compose users to override
  the subnet, each node's static IP, and each published gRPC, HTTP, and event
  port through `RAFTKV_*` environment variables. Peer addresses and container
  IP assignments use the same node-IP variables.
- **Consequences:** A clean clone can use an isolated subnet and host-port range
  without stopping or deleting another project's containers or volumes. The
  default remains unchanged for existing users. The PowerShell quick start
  documents the override set; clean-clone verification records the exact
  addresses and result.
