# ADR-0017: Keep the Former Leader Stopped During the Local-Read Probe

- **Context:** The first `local-read` chaos probe used `docker kill` against a container configured with `restart: unless-stopped`. Docker restarted the former leader before the majority-side write completed, allowing it to catch up and making the probe ineffective.
- **Choice:** Use an explicit `docker stop` for this controlled probe. Docker does not automatically restart a manually stopped container; after the majority commits its newer value, the harness starts the stopped node while the majority remains paused.
- **Consequences:** The restarted node's persisted state is stale when the local-read mutation serves the probe GET. The measured 5-minute run returned `before-failover` after `after-failover` had committed and the checker rejected the actual recorded witness. Random kill/restart nemesis behavior remains unchanged.
