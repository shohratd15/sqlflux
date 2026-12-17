# ADR 0002: Lock-Free Atomic Topology Snapshots

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

In high-throughput Go services (tens of thousands of SQL queries per second across hundreds of concurrent goroutines), every query passes through the router to pick a target shard and node.

Using a `sync.RWMutex` around cluster state (`Master` and `Slaves` slices) introduces two severe problems:
1. **Cache-Line Contention:** Even `RLock()` / `RUnlock()` performs atomic increments/decrements on a shared reader counter, causing cross-core cache-line invalidation under high concurrency.
2. **Tail-Latency Spikes:** Whenever a background `HealthChecker` or failover routine acquires `Lock()`, all concurrent readers stall until in-flight readers drain and the writer releases the lock.

## Decision

The query execution hot path MUST be **100% lock-free** — no `sync.Mutex` or `sync.RWMutex` is permitted during shard selection, node selection, circuit-breaker evaluation, or metric recording.

1. **Immutable Snapshots in `atomic.Pointer[Topology]`:**
   Each cluster stores its active routing state inside an `atomic.Pointer[Topology]`, where `Topology` (`Master *Node`, `Slaves []*Node`, `SplitBrain bool`) is strictly immutable after publication.
2. **Copy-on-Write Publication:**
   `HealthChecker`, reactive failover, and `UpdateShards` construct a brand-new `&Topology{...}` with a fresh `Slaves` slice and publish it via `topology.Store(newTopo)`.
3. **Atomic Counters & Balancers:**
   - `RoundRobin` uses `atomic.Uint64`.
   - `Random` uses Go 1.22+'s lock-free `math/rand/v2`.
   - Passive circuit breaker state uses `atomic.Uint64` (consecutive failures) and `atomic.Int64` (cooldown deadline).
   - `Stats` counters use `atomic.Uint64`.

## Alternatives Considered

- **`sync.RWMutex`:** Simple to write, but suffers measurable cache contention on multi-core machines and stalls readers during failover writes.
- **Channel-based actor loop:** Serializes all routing decisions through one goroutine, creating a severe bottleneck.

## Consequences

- **Positive:** Constant-time, zero-allocation reads on the hot path; zero head-of-line blocking during health checks or failovers; naturally race-free under `go test -race`.
- **Negative:** Writers allocate a small `Topology` struct and slice per topology change (typically once every few seconds or only on role transitions), which is negligible compared to query volume.
