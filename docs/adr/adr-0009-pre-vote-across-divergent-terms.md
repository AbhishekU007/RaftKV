# ADR-0009: Pre-Vote Across Divergent Terms

- **Context:** After a partition, nodes can have different persistent terms. Requiring a pre-vote request to be exactly one term above each receiver can prevent a higher-term candidate from ever regaining quorum.
- **Choice:** Grant a pre-vote only when its proposed term is greater than the receiver's current term, the receiver is not leader, recent leader contact has expired, and the candidate log is up to date.
- **Consequences:** A pre-vote still does not persistently change term or vote, but term divergence no longer blocks liveness after faults heal.
