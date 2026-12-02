# ADR-0015: Preserve Static Peer Addresses During Partition Healing

- **Context:** The Compose cluster advertises static peer addresses (`172.30.0.11`–`.13`). During reproduction, `n1` was reallocated from `172.30.0.11` to `172.30.0.2` after a disconnect/reconnect without its prior address; peers still targeted `.11`, so `awaitLeader` could not observe a stable, converged three-node leader.
- **Choice:** Capture the container's IPv4 address before disconnecting and reconnect it with that address and its Compose alias. Keep the peer list and service addresses static.
- **Consequences:** The harness regression checks the reconnect command preserves both IP and alias. The four measured chaos runs all completed leader discovery and passed; their evidence is in the [1m](../results/phase6-chaos-1m.md), [15m](../results/phase6-chaos-15m.md), [1h](../results/phase6-chaos-1h.md), and [44m](../results/phase6-chaos-44m.md) reports.
