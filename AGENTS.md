# AGENTS.md

This file provides guidance to AI coding agents working in this repository. Read [`docs/prd.md`](docs/prd.md) and [`docs/ticket.md`](docs/ticket.md) before starting any task.

## Commands

```bash
make test                                       # go test ./...
make race                                       # go test -race -count=1 ./...
make lint                                       # go vet ./...
make chaos SEED=42                              # deterministic chaos + linearizability run
make bench                                      # run kvbench and write CSV to bench/results/
go test -race -v ./pkg/raft -run TestElection   # run a single test with race detector
go test -race -v ./test/chaos -seed=42          # replay a specific chaos seed
```

Supported Go version: **Go 1.23+**.

Always run `go test -race ./...` before closing a ticket. Any failure in randomized or chaos tests must print its exact `-seed=<N>` so it can be replayed deterministically.

## Architecture

This repository implements a linearizable, fault-tolerant key-value store (`Get`, `Put`, `Delete`) replicated across 3–5 nodes using the extended Raft consensus algorithm (Ongaro & Ousterhout, 2014), built from scratch in Go.

### Request path

1. `pkg/client` assigns a monotonic `(ClientID, SeqNum)` and sends `ClientRequest` to the cached `leaderHint` (retrying on `ErrNotLeader` or timeout with jittered backoff).
2. `pkg/kv` receives the request on the leader, encodes `Command`, submits it to `pkg/raft.Node.Propose`, and waits on an index-keyed notification channel (or leadership loss / context cancellation).
3. `pkg/raft` appends the entry to its persisted log, replicates it via `Transport` (`pkg/simnet` in P0–P2, optional TCP in P3), advances `commitIndex` once a quorum acknowledges an entry from `currentTerm`, and emits committed `ApplyMsg` values in strict ascending index order.
4. `pkg/kv`'s apply loop checks `(ClientID, SeqNum)` against its deduplication table, applies `Put`/`Delete`/`Get` to the KV map, caches the reply, wakes any waiting client handler, and triggers log compaction when log size exceeds `SnapshotThreshold`.

### Persisted versus volatile state

This boundary governs every change in `pkg/raft` and `pkg/storage`.

- **Persisted before RPC reply (crash-critical):** `currentTerm`, `votedFor`, `log[]`, and the latest committed snapshot (`lastIncludedIndex`, `lastIncludedTerm`, serialized KV map + client dedup table). Never send a `RequestVote` grant, `AppendEntries` success, or vote request before persisting updated `currentTerm`, `votedFor`, or `log[]` to `Storage`.
- **Volatile on all nodes (reconstructed on boot):** `commitIndex` (starts at `lastIncludedIndex`), `lastApplied` (starts at `lastIncludedIndex`), role (`Follower`), and election timer state.
- **Volatile on leaders only (reinitialized on election):** `nextIndex[]` (initialized to `lastLogIndex + 1`) and `matchIndex[]` (initialized to `0`).
- **Disk layout (`pkg/storage`):**
  - `meta.bin` (`RKVM` magic) and `snapshot.bin` (`RKVS` magic) are written via temp file → `fsync` → atomic `rename` → parent directory `fsync`, protected by CRC32C.
  - `wal.bin` (`RKVL` magic) is append-only with per-record CRC32C. On boot, a torn tail record is truncated cleanly to the last valid record; mid-file or header corruption fails closed.

### Log indexing and snapshots

- `log[0]` is always a **sentinel entry** carrying `(lastIncludedIndex, lastIncludedTerm)`.
- Never index the underlying Go slice directly with a Raft log index. Always route through log helper methods (`sliceIndex`, `entryAt`, `lastIndex`, `lastTerm`) so compaction and `InstallSnapshot` cannot introduce off-by-one bugs.
- Every snapshot must include **both** the KV map and the client deduplication table (`map[ClientID]LastResult`); omitting the dedup table breaks at-most-once semantics after restart or `InstallSnapshot`.

### Concurrency, locking, and determinism

- **Never hold the Raft mutex across network RPCs, disk `fsync`, or `ApplyCh` channel sends.** Copy the minimal state needed, release the lock, perform the I/O or send, then re-acquire and re-validate `currentTerm` and role before applying the result.
- **Deep-copy across node boundaries:** `pkg/simnet` deep-copies every RPC argument and reply so two simulated nodes never share slice or map backing memory.
- **No global randomness in consensus or chaos code:** always use a local `*rand.Rand` (via `math/rand/v2`) seeded from the test's explicit `-seed` so failures reproduce identically.
- **Clean shutdown:** every goroutine spawned by a node or client must terminate when `Stop()` / context cancellation runs; leak-free shutdown is required under `go test -race`.

### Verification and benchmarks

- **Five Raft safety properties** (`pkg/raft/invariants.go`): Election Safety, Leader Append-Only, Log Matching, Leader Completeness, and State-Machine Safety are checked continuously in integration and chaos tests.
- **Linearizability** (`test/linearizability`): concurrent client histories under crashes, restarts, and partitions are checked with `github.com/anishathalye/porcupine`; failures write an HTML timeline under `artifacts/` (git-ignored).
- **Honest measurements:** never invent, extrapolate, or hard-code benchmark results. All numbers reported in `docs/benchmarks.md`, `docs/prd.md`, and `README.md` must come from actual committed CSV runs in `bench/results/` with hardware, Go version, and git SHA metadata. Leave unmeasured values as `[TBD]`.

## Invariants to preserve

- Implement consensus strictly from the extended Raft paper; never import `etcd/raft`, `hashicorp/raft`, or copy MIT 6.5840 lab code.
- Persist `currentTerm`, `votedFor`, and `log[]` before responding to any RPC that depends on them.
- Enforce Raft §5.4.2 (Figure-8 rule): a leader may only advance `commitIndex` for entries whose `Term == currentTerm`.
- Never serve a stale `Get` from a deposed leader; reads must be linearizable.
- Keep `log[0]` as the snapshot sentinel `(lastIncludedIndex, lastIncludedTerm)` and include the dedup table inside every snapshot.
- Never hold locks across RPCs or `ApplyCh` sends; keep `go test -race ./...` 100% clean.
- Keep all randomized/chaos tests reproducible from `-seed=<N>`.
- Never commit `artifacts/`, temp data directories, or fabricated benchmark numbers.
- Do not push, tag, or create releases unless explicitly authorized by the user.

## Documentation

- [`docs/prd.md`](docs/prd.md) — Source of truth for scope (P0–P3), locked decisions, data contracts (§8), verification requirements, and resume templates.
- [`docs/ticket.md`](docs/ticket.md) — Engineering roadmap, ticket statuses, and milestone exit gates.
- [`docs/design.md`](docs/design.md) — Living architecture notes, locking/WAL details, and bugs caught during testing.
- [`docs/benchmarks.md`](docs/benchmarks.md) — Reproducible benchmark methodology and measured results tables.
- [`README.md`](README.md) — Public overview, quickstart commands, and headline verified results.
