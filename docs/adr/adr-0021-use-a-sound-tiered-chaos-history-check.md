# ADR-0021: Use a Sound Tiered Chaos-History Check

- **Context:** Large faulted histories can exhaust the bounded full-history search even when outcome-unknown writes introduce no observable value constraint.
- **Choice:** First remove only outcome-unknown PUT/CAS operations whose values are not observed by completed GET/CAS results. A linearizable reduced history proves the original history linearizable because pending operations may be omitted. If that tier cannot prove linearizability, fall back to the existing bounded full-history search; preserve `INCONCLUSIVE` as a failed gate.
