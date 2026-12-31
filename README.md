# arcux

> A distributed, transactional key-value database with **per-table tunable consistency**, written from scratch in Rust.

Arcux is built entirely from scratch: the consensus protocol, the storage engine, and the transaction system are hand-rolled — no `raft-rs`, no RocksDB. Building them is the point.

The core idea is **per-table tunable consistency**: instead of forcing an entire cluster to live under one consistency model, each table decides at creation time whether it should be `CP` (strongly consistent) or `AP` (always available, eventually consistent). That choice routes every read and write on the table through a genuinely different code path underneath.

```text
arcux> create table ledger cp     -- Percolator 2PC + Raft + TSO  → Snapshot Isolation
arcux> create table likes  ap     -- leaderless W=1 + HLC + LWW   → always available
```

One storage engine, one cluster, two consistency regimes — chosen at `create table`, not toggled per request. (The KV API is gRPC; a SQL layer over it is roadmap, not built.)

## Why per-table consistency

Not all data needs the same guarantee. Ledger-grade data needs a snapshot-isolated, all-or-nothing commit even under contention; signal-grade data — counters, presence, telemetry — just needs to keep accepting writes, even when replicas are briefly out of sync. Arcux lets both live in the same cluster, on the same storage engine, distinguished only by how the table was declared — strong consistency where correctness matters, availability where it doesn't, without running two separate systems.

## How it works

### The keyspace is sharded into regions

The keyspace is cut into contiguous **regions** — `[start, end)` ranges, one per table. A table is a number (a 4-byte id allocated by PD), and every key it holds is stored under that id: table `id` owns exactly `[be32(id), be32(id+1))`. So a table's region ends precisely where the next table's begins, and **every region is a table** — there is no space between two tables for anything to fall into. Region count is `1 + tables`. This is range-sharding (as in CockroachDB/TiKV, both of which likewise put a table id in the key), so a table scan stays a contiguous read.

Table `0` is `default`: the table an omitted table name resolves to, so `put k v` works before you have declared anything.

### The catalog decides the regime

The **catalog** is the `table → regime` map. PD owns it: a `create table` is committed through PD's Raft log, which allocates the id and carves the region, and every node learns the result from the assignment that rides on its next heartbeat. Consistency is chosen only here — nothing is negotiated per request.

```mermaid
flowchart LR
    subgraph Catalog["PD's catalog (name → id → regime)"]
        direction LR
        C1["default → 0 → CP"]
        C2["ledger → 1 → CP"]
        C3["clicks → 2 → AP"]
        C4["orders → 3 → CP"]
    end

    Catalog -->|allocates ids, carves regions| KS

    subgraph KS["Keyspace: one region per table, no gaps"]
        direction LR
        R0["default\n[-inf, be32 1)\nCP"]
        R1["ledger\n[be32 1, be32 2)\nCP"]
        R2["clicks\n[be32 2, be32 3)\nAP"]
        R3["orders\n[be32 3, +inf)\nCP"]
        R0 --- R1 --- R2 --- R3
    end

    R0 --> RAFT["Raft consensus group"]
    R1 --> RAFT
    R3 --> RAFT
    R2 --> LL["Leaderless replica set"]

    style R0 fill:#2563eb,color:#fff
    style R1 fill:#2563eb,color:#fff
    style R3 fill:#2563eb,color:#fff
    style R2 fill:#d97706,color:#fff
```

### CP regions: Raft groups with a leader

Each `CP` region is its own **independent Raft consensus group**, with its own leader, log, and majority — a node hosting several CP regions runs several Raft groups in parallel. A write commits once replicated to a **majority** of the region's voters, giving Snapshot Isolation and zero acknowledged-write loss across a leader failure.

Multi-key transactions use a **Percolator-style two-phase commit**: prewrite every region's slice (primary first), commit the transaction's **primary** key as the single linearization point, then finalize the secondaries. Regions only ever need to agree with the primary, not each other. A coordinator that crashes mid-commit leaves cleanup to the next reader that meets the lock — recovery is a property of the protocol, not a separate subsystem.

```mermaid
sequenceDiagram
    participant Cl as Client
    participant Co as Coordinator
    participant P as Primary region (Raft leader)
    participant S as Secondary regions

    Cl->>Co: begin transaction, write keys
    Co->>P: prewrite primary key
    Co->>S: prewrite secondary keys
    P-->>Co: locked (primary written)
    S-->>Co: locked (secondaries written)
    Co->>P: commit primary (linearization point)
    P-->>Co: committed
    Co-->>Cl: transaction acknowledged
    Co->>S: finalize secondaries (async)
    Note over Cl,S: A reader hitting a leftover lock asks the primary<br/>for the transaction's fate and rolls the key forward or back.
```

A client that hits a non-leader replica gets redirected (`NotLeader`) and retries against the current leader, transparently, via the client SDK's cluster mode.

Reads take the same care. A leader does **not** answer from its own state just because it believes
it leads — a leader cut off from the cluster believes that indefinitely, and would return values
the rest had already replaced. It first confirms a majority still follows it (ReadIndex), and a
leader that cannot hear a majority within an election timeout steps down rather than keep
answering.

CP regions are also **self-healing**, if the cluster has a spare node (more nodes than `--replicas`): when a node has been silent for five minutes (`arcux-pd --replace-after <seconds>`), its replicas are rebuilt without operator action. The region's leader adds the spare as a non-voting **learner** (so the cold replica never stalls writes), promotes it to voter once it has caught up, and only then drops the dead member. A node that returns after being replaced becomes a spare.

### AP regions: leaderless, always available

Each `AP` region has **no leader and no Raft log**. Whichever node a write reaches becomes the coordinator: stamp it with the local **Hybrid Logical Clock**, apply locally, ack the client immediately (W=1), and fan it out best-effort to the other replicas — an unreachable peer doesn't block the write. Conflicts resolve by **Last-Writer-Wins** on the HLC timestamp, so convergence needs no coordination.

Because fan-out is best-effort, a down replica could otherwise miss a key forever. Two mechanisms guarantee replicas **converge** once reachable again:

- **Read-repair** — an AP read consults the replicas, returns the LWW winner, and heals any stale replica inline.
- **Anti-entropy** — a background pass diffs each replica's data via **Merkle tree** digests and transfers only the entries under leaves that differ, so every key converges whether or not it's ever read.

```mermaid
sequenceDiagram
    participant Cl as Client
    participant N1 as Node A (coordinator)
    participant N2 as Node B (replica)
    participant N3 as Node C (replica, unreachable)

    Cl->>N1: put(key, value)
    N1->>N1: stamp with local HLC, apply locally
    N1-->>Cl: ack (W=1, immediate)
    N1--)N2: fan-out write (best-effort)
    N1--)N3: fan-out write (fails — partition)
    Note over N3: N3 misses the write until it heals

    rect rgba(217,119,6,0.12)
    Note over Cl,N3: Convergence, once N3 is reachable again
    Cl->>N3: get(key)
    N3->>N2: read-repair: consult replicas
    N2-->>N3: return LWW winner by HLC
    N3-->>Cl: value (and N3 heals inline)
    end

    rect rgba(217,119,6,0.12)
    Note over N1,N3: Anti-entropy (background)
    N1->>N3: exchange Merkle-tree digests
    N3-->>N1: diverging leaves
    N1--)N3: transfer only the differing entries
    end
```

Together they make AP not just available *during* a partition but provably consistent *after* it heals.

### One engine, one cluster

CP and AP regions coexist on the same nodes, writing into the **same underlying storage engine** — the regime only decides how a write gets *ordered and replicated* before it lands, not where it's stored. Adding an `AP` table next to a `CP` table is just another `create_table` call; no second cluster, no separate infrastructure.

```mermaid
flowchart TD
    Cl["Client: put table key value"]

    Cl -->|CP TABLE| RR["Region Router"]
    RR --> RL["Raft Leader"]
    RL --> WAL["Write-Ahead Log"]
    WAL --> MAJ["Replicate: wait for majority"]
    MAJ --> MT1["Apply to Memtable"]
    MT1 --> S1["SUCCESS\ncommit_ts returned to client"]

    Cl -->|AP TABLE| LN["Local Node (coordinator)"]
    LN --> HLC["Stamp with HLC"]
    HLC --> MT2["Apply to Memtable"]
    MT2 --> S2["SUCCESS\nacknowledged immediately, W=1"]
    S2 -.->|async, after success already returned| FO["Fan-out to peer replicas"]

    S1 --> Eng[("Shared Storage Engine\nWAL, MVCC, LSM-Tree: the same engine underneath both paths")]
    S2 --> Eng

    style Cl fill:#111827,color:#fff
    style RR fill:#dbeafe,color:#1e3a8a
    style RL fill:#dbeafe,color:#1e3a8a
    style WAL fill:#dbeafe,color:#1e3a8a
    style MAJ fill:#dbeafe,color:#1e3a8a
    style MT1 fill:#dbeafe,color:#1e3a8a
    style LN fill:#fef3c7,color:#92400e
    style HLC fill:#fef3c7,color:#92400e
    style MT2 fill:#fef3c7,color:#92400e
    style S1 fill:#d1fae5,color:#065f46
    style S2 fill:#d1fae5,color:#065f46
    style FO fill:#fff,stroke:#d97706,stroke-dasharray: 4 4,color:#92400e
    style Eng fill:#111827,color:#fff
```

## Architecture at a glance

```mermaid
flowchart TD
    Cl["Client SDK"] -->|routes key to owning region\nand, for CP, to that region's leader| Node

    PD["Placement Driver (its own Raft group)\ncatalog · TSO · region table · membership"]
    PD -->|heartbeat reply: regions, voters,\ntable ids, peer addresses, replica target| Node

    subgraph Node["Node (tonic gRPC server)"]
        Cat["Catalog copy: name → id → regime\n(copy-on-write, replaced on each assignment)"]
        Rec["Reconcile: found new regions,\ninstall routes, grow toward the target"]
        CP["CP region → Raft group"]
        AP["AP region → leaderless set"]
        Eng[("Shared storage engine\nWAL · MVCC · LSM/SSTables")]

        Cat --> Rec
        Rec --> CP
        Rec --> AP
        CP -->|replicated log,\nmajority commit,\nleader election| Eng
        AP -->|local write +\nbest-effort fan-out,\nHLC + LWW| Eng
    end

    Node -.->|reports the regions it hosts,\nand the voters of those it leads| PD

    style PD fill:#111827,color:#fff
    style CP fill:#2563eb,color:#fff
    style AP fill:#d97706,color:#fff
    style Eng fill:#4b5563,color:#fff
```

PD is the only thing a node is configured with. It allocates every table id inside its own Raft
log — so two nodes can never give one name two ids — and hands back, on every heartbeat, the
regions this node should host, who the other voters are, where to reach them, and how many voters
each region should end up with.

## System guarantees

| Property | CP tables | AP tables |
| --- | --- | --- |
| Consistency | Snapshot Isolation (MVCC + Percolator) | Eventual consistency, Last-Writer-Wins by HLC |
| Availability | Requires a Raft majority to accept writes | Always accepts writes, even mid-partition |
| Durability | Majority-persisted before ack | Locally WAL-persisted before ack |
| Ordering authority | PD's Raft-replicated Timestamp Oracle — one source, so no two transactions share a timestamp | Per-node Hybrid Logical Clock |
| Reads | Served only by a leader that has **confirmed** it still leads (ReadIndex: a majority acks a heartbeat sent after the read arrives) | Any replica, returning the Last-Writer-Wins winner, healed inline by read-repair |
| A write it cannot confirm | Reported `undetermined` — appended but not confirmed committed, so it may still apply; read the key back rather than retrying blindly | Acked locally; convergence handles the rest |
| Multi-key transactions | Percolator 2PC across regions; the primary key's commit is the one linearization point | Not offered — autocommit writes only, by design |
| Losing a node | Serves through a minority loss; a spare node, if there is one, replaces a node that stays silent | Writes continue on any reachable replica; stragglers heal by read-repair and anti-entropy |

## What's in each crate

| Crate | Role |
| --- | --- |
| [`engine/`](engine/) (`arcux-engine`) | The storage engine: write-ahead log, MVCC over an LSM tree, crash recovery, and single-node Percolator transactions. |
| [`rpc/`](rpc/) | The gRPC wire contract (`kv`/`raft`/`pd` protobufs) and generated code. Frozen and append-only — field numbers are never reused, every schema change bumps one `VERSION` counter (at **v24**) and appends a changelog clause, and a test pins the value so a forgotten bump fails loudly. |
| [`pd/`](pd/) (`arcux-pd`) | The Placement Driver: the cluster's **catalog** (table name → id → regime), timestamp oracle, region registry, per-node membership and failure detection. Replicated over a durable Raft log — one node by default, `--cluster 3` for a group — so neither a PD leader failure nor a full-cluster restart regresses the timestamp oracle or loses a table. Every node is started with `--pd` and learns its regions, the catalog, and its peers' addresses from PD. |
| [`raft/`](raft/) (`arcux-raft`) | The hand-rolled Raft consensus core: election, replication, commit safety, persistence, snapshotting, membership changes, non-voting learners, leadership transfer — built transport-free and proven deterministically. |
| [`server/`](server/) (`arcux-server`) | The `tonic` server: binds Raft groups to regions, runs the AP leaderless path, hosts the consistency catalog, and serves the KV/PD RPCs. See the file breakdown below. |
| [`raft-wal/`](raft-wal/) (`arcux-raft-wal`) | The durable `Storage` implementation behind Raft — a crash-safe append log with torn-tail recovery, shared by data nodes and PD so there is one copy of it. |
| [`client/`](client/) (`arcux-client`) | The async client SDK and the `arcux` interactive shell: region-aware routing, a cached table name → id map, and transparent retry on stale routes, leader changes, or a mid-election window. |

Inside `server/`:

- `lib.rs` — the node's state, and opening and serving it.
- `service.rs` — the gRPC handlers; `wire.rs` builds the outcomes they return.
- `placement.rs` — heartbeats to PD, adopting its assignment, starting regions.
- `cp.rs` — reads and writes on CP regions; `apply.rs` applies log entries and snapshots to the engine.
- `clock.rs` — where CP timestamps come from: PD's oracle, or a local one without PD.
- `raft_group.rs` — per-region Raft group driver (one actor thread owns one group).
- `multiraft.rs` — many region groups multiplexed over one transport, keyed by `group_id`.
- `hlc.rs` / `ap.rs` — the AP path: HLC timestamps, leaderless fan-out, read-repair and the anti-entropy pass.
- `anti_entropy.rs` — Merkle digests and the Last-Writer-Wins merge.
- `catalog.rs` — the node's copy of PD's catalog: a copy-on-write `name → id → regime` map, replaced wholesale on each assignment and read under one `Arc` clone on the request path.
- `pd_link.rs` — the connection to PD, following its leader.
- `memlock.rs` — in-flight fast-path writes that a read must wait for.
- `upreplicate.rs` — the membership planner: the next change that moves a region toward the voter set PD wants, whether it is growing or replacing a dead node.

## Build & test

Requires the Rust toolchain ([rustup](https://rustup.rs)); the version is pinned in `rust-toolchain.toml`.

```bash
cargo build --workspace                      # build everything
cargo test --workspace                       # the full suite
cargo clippy --workspace --all-targets       # expected clean
```

The suite is two distinct styles, and which one a test belongs to is a deliberate choice.
**Protocol tests** — Raft, PD-on-Raft — run the real protocol in-process
with no sockets and no wall clock, so partitions, restarts and message reordering are exact and a
failure reproduces every time. **End-to-end tests** spin up real nodes on real ports, and cover
the wiring the deterministic ones cannot: leader redirection, cluster formation, AP fan-out.

## Try it: CP and AP tables side by side

Start PD — it holds the catalog, allocates table ids and assigns regions — then a node:

```bash
cargo run -p arcux-pd                                     # terminal 1
cargo run -p arcux-server -- --pd 127.0.0.1:2379 \
  --listen 127.0.0.1:50071 --data ./arcux-n1              # terminal 2
```

A node is told where PD is, never who its peers are: PD assigns its regions and hands it the other
voters' addresses, the way a TiKV store is given `--pd-endpoints` alone.

In another terminal, use the interactive shell to write to both regimes:

```bash
ARCUX_ADDR=http://127.0.0.1:50071 cargo run -p arcux-client --bin arcux
```

| Command | What it does |
| --- | --- |
| `create table <name> <cp\|ap>` | Create a table live, no restart. |
| `tables` | List every table with its id and CP/AP regime. |
| `use <table>` | Select a session default table, so `put`/`get`/`delete`/`scan` can drop `<table>`. |
| `put <key> <value>` | Write a value — CP or AP, depending on the table. |
| `get <key> [read_ts]` | Read the latest value, or a snapshot at `read_ts`. |
| `delete <key>` | Delete a key. |
| `scan <start> <end> [limit]` | Range scan within a table. |

```text
arcux> put balance 100               # no setup at all — this is the built-in `default` table
arcux> get balance

arcux> create table ledger cp        # OK  table 1 in region 2
arcux> create table likes ap         # OK  table 2 in region 3
arcux> tables
   ID  NAME     REGIME
    0  default  CP
    1  ledger   CP
    2  likes    AP

arcux> use ledger                    # so put/get/delete/scan can drop <table>
arcux> put acct1 500                 # CP table — strongly consistent, via Raft
arcux> get acct1

arcux> use likes
arcux> put post1 tap                 # AP table — leaderless HLC/LWW
arcux> scan                          # whole-table scan; keys come back as you wrote them
```

A `put` on a CP table waits for Raft quorum before returning; a `put` on an AP table returns
immediately — this is the CP/AP trade-off, visible from the terminal.

Creating a table is one split of the keyspace tail. The new table's id is above every id ever
issued, so the range it takes is empty by construction — there is no data to move, and nothing to
check. A table created against any node is usable through every other one as soon as PD's
assignment reaches it.

For a real multi-node cluster (so you can see per-region leader election and AP fan-out across
nodes), start three servers against the same PD with different ids and ports, then point the shell
at all three endpoints — it auto-discovers and follows the current leader:

```bash
cargo run -p arcux-server -- -n 1 --pd 127.0.0.1:2379 --listen 127.0.0.1:50061 --data ./arcux-n1
cargo run -p arcux-server -- -n 2 --pd 127.0.0.1:2379 --listen 127.0.0.1:50062 --data ./arcux-n2
cargo run -p arcux-server -- -n 3 --pd 127.0.0.1:2379 --listen 127.0.0.1:50063 --data ./arcux-n3

ARCUX_CLUSTER=3 cargo run -p arcux-client --bin arcux
```

The cluster assembles itself. The first node to register founds each region alone; as the others
register, PD lists them as wanted voters, and each region's leader adds them by membership change
— as a learner first, promoted once it has caught up — until the region has `--replicas` voters
(default 3). A table created after that starts with all three.

The log narrates it, starting with what the first node is still short of:

```text
[raft region 1] node 1: founded with 1 of 3 voters — no redundancy yet; waiting for 2 more node(s) to register
[raft region 1] node 1: LEADER    — won term 1, now serving writes
[raft region 1] node 1: changing replicas — AddLearner(2)
[raft region 1] node 1: changing replicas — AddNode(2)
```

Founding alone is not a quorum being skipped: the region's Raft configuration really is `{1}` at
that moment, so a majority is 1 of 1. It does mean an acknowledged write lives on one machine
until the others join, which is what the first line is there to say.

## Read latency

The engine doesn't compact yet, so SSTables pile up, and a read used to look in every one of them. Each SSTable now carries a bloom filter, so a read skips the tables that cannot hold its key:

| SSTables | hot read P50, before | now | missing-key read P99, before | now |
| ---: | ---: | ---: | ---: | ---: |
| 7 | 10µs | 4µs | 13µs | 2µs |
| 22 | 24µs | 4µs | 45µs | 3µs |
| 44 | 45µs | 4µs | 88µs | 4µs |
| 74 | 73µs | 5µs | 144µs | 7µs |

*macOS aarch64, 14 cores, release build, fsync off, 256 KiB memtable, 60,000 records, seed 42.*

The filter matters even for keys that exist. Every read first checks whether the key is locked by an in-flight transaction, and an unlocked key's check used to find nothing in table after table. Reads also no longer share a lock while they read files, so they scale with threads. Checking each filter still costs a little, and range scans still visit every table, so leveled compaction remains the lasting fix.

## What it doesn't do yet

The project ships narrow versions of features and records the gap rather than faking generality.
What is deliberately absent, and why:

| Not built | Why / what it would take |
| --- | --- |
| **Serializable isolation** | CP tables give Snapshot Isolation, so write skew is possible. Lifting it needs write-skew detection (SSI). |
| **A SQL layer** | The API is gRPC KV. A PostgreSQL wire protocol and planner sit above this core, untouched by it. |
| **Compaction, block cache** | Every memtable freeze writes an SSTable that is never merged. Bloom filters keep point reads fast, but disk use and range scans grow; the manifest and leveled compaction are the next work. |
| **Garbage collection of old versions** | Every version is kept, so a region's snapshot grows with its history, and it is sent as one message. |
| **`DROP TABLE` / `ALTER … SET consistency`** | Dropping leaves a dead id range mid-keyspace, which wants region merge first. A regime is immutable by design. |
| **Cleaning up after a replaced node** | If it returns, its old copy of the data stays on its disk. Replacements always go to the lowest-numbered spare, not the least loaded. |
| **Retrying a write whose outcome is unknown** | A write appended to a leader's log that the leader cannot confirm comes back as `undetermined`: it may still commit under the next leader. Idempotency keys (Phase 2b) would make such a retry safe; until then the caller reads the key back. |
| **Rebalancing and live region move** | Placement beyond the replica target, leadership balancing, and moving a populated region all need per-region engine isolation and a scoring rule. |
| **Request idempotency and backpressure** | A retried autocommit could commit twice; there is no admission limit yet. |
| **Geo-distribution, follower reads** | The TSO is a single logical authority, sized for one datacenter. |

The on-disk format has changed three times: when table keys became numeric ids; when CP timestamps
moved to PD's oracle (a directory stamped by per-node clocks holds versions far above anything PD
now issues, so new writes would land beneath them and reads would return the old values); and when
stored keys gained a terminator, so that versions of `k10` no longer sort among those of `k1`. A
directory from before any of these changes is **refused with a clear error rather than migrated** —
there is no production data to migrate, and silently opening one would serve wrong answers.

## License

Dual-licensed under MIT or Apache-2.0.

## Author

Ramkumar M
