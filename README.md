# arcux

> A distributed key-value database where **each table chooses its own consistency**. Written from scratch in Rust.

You pick one of two kinds when you create a table:

- **CP**: strongly consistent. A write is confirmed once a majority of nodes has it. Use it for data that must be right, like balances and orders.
- **AP**: always available. Any node confirms a write at once, and the copies catch up later. Use it for data that must keep flowing, like likes and counters.

Both kinds live in one cluster, on one storage engine. The consensus protocol, storage engine and transactions are all hand-written: no `raft-rs`, no RocksDB. Building them is the point.

<p align="center">
  <img src="assets/write-path.svg" width="900" alt="The same write on two tables. CP: the leader copies it to the other nodes and answers once two of three have it. AP: the node answers at once, then copies it out, and a node that was unreachable is caught up when it returns.">
</p>

*The order of steps is real; the speed is slowed down to follow.*

## Try it

You need [Rust](https://rustup.rs). Use one terminal for each command:

```bash
cargo run -p arcux-pd                                # 1. the Placement Driver
cargo run -p arcux-server -- --pd 127.0.0.1:2379     # 2. a node
cargo run -p arcux-client --bin arcux                # 3. the shell
```

<p align="center">
  <img src="assets/shell.svg" width="900" alt="A shell session: create a CP table and an AP table, then write to and read from each.">
</p>

| Command | What it does |
| --- | --- |
| `create table <name> <cp\|ap>` | Create a table, no restart needed |
| `tables` | List the tables and their kind |
| `use <table>` | Pick a table, so you can leave its name out below |
| `put [table] <key> <value>` | Write a value |
| `get [table] <key>` | Read a value |
| `delete [table] <key>` | Delete a key |
| `scan [table]` | List a table's keys and values |

With no table name, commands use the built-in `default` table, which is CP.

<details>
<summary>Run a three-node cluster</summary>

Keep everything above running, and add two more nodes:

```bash
cargo run -p arcux-server -- -n 2 --pd 127.0.0.1:2379 --listen 127.0.0.1:50052 --data ./arcux-n2
cargo run -p arcux-server -- -n 3 --pd 127.0.0.1:2379 --listen 127.0.0.1:50053 --data ./arcux-n3
```

Then open a shell that knows all three and follows the leader:

```bash
ARCUX_ADDR=http://127.0.0.1:50051,http://127.0.0.1:50052,http://127.0.0.1:50053 cargo run -p arcux-client --bin arcux
```

You never tell a node who the others are; the Placement Driver does. Your tables are copied to the new nodes as they join, up to `--replicas` copies (3 by default). Until then, a confirmed write is on one machine only.

</details>

## How it works

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#e8ecf1", "primaryTextColor": "#1f2937", "primaryBorderColor": "#a3adba", "lineColor": "#768390", "edgeLabelBackground": "#e8ecf1", "clusterBkg": "#80808018", "clusterBorder": "#a3adba", "titleColor": "#768390"}}}%%
flowchart TD
    Cl["Client SDK"] -->|reads and writes| Node

    PD["Placement Driver<br/>tables, regions, timestamps"]
    PD -->|which regions to host, and with whom| Node

    subgraph Node["Node"]
        Cat["Copy of the catalog"]
        Rec["Starts and grows its regions"]
        CP["CP region: Raft group"]
        AP["AP region: no leader"]
        Eng[("Shared storage engine")]

        Cat --> Rec
        Rec --> CP
        Rec --> AP
        CP -->|after a majority has it| Eng
        AP -->|at once| Eng
    end

    Node -.->|heartbeats| PD

    classDef cp fill:#dbeafe,stroke:#8fb3e6,color:#1f2937
    classDef ap fill:#d3f0ea,stroke:#7fc4b6,color:#1f2937
    class CP cp
    class AP ap
```

- **Nodes** store the data and answer clients.
- **The Placement Driver (PD)** keeps the list of tables, decides which nodes hold which data, and hands out timestamps. It can run as a group of three, so it is not a single point of failure.

### Tables and regions

Each table's data is one **region**: a continuous range of keys, copied to several nodes. The table's kind decides how those copies are kept in step.

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#e8ecf1", "primaryTextColor": "#1f2937", "primaryBorderColor": "#a3adba", "lineColor": "#768390", "edgeLabelBackground": "#e8ecf1", "clusterBkg": "#80808018", "clusterBorder": "#a3adba", "titleColor": "#768390"}}}%%
flowchart LR
    subgraph Catalog["PD's catalog"]
        direction LR
        C1["default: CP"]
        C2["ledger: CP"]
        C3["clicks: AP"]
        C4["orders: CP"]
    end

    Catalog -->|one region per table| KS

    subgraph KS["Regions"]
        direction LR
        R0["default<br/>CP"]
        R1["ledger<br/>CP"]
        R2["clicks<br/>AP"]
        R3["orders<br/>CP"]
        R0 --- R1 --- R2 --- R3
    end

    R0 --> RAFT["Raft group with a leader"]
    R1 --> RAFT
    R3 --> RAFT
    R2 --> LL["Replicas with no leader"]

    classDef cp fill:#dbeafe,stroke:#8fb3e6,color:#1f2937
    classDef ap fill:#d3f0ea,stroke:#7fc4b6,color:#1f2937
    class C1,C2,C4,R0,R1,R3,RAFT cp
    class C3,R2,LL ap
```

### CP tables

Each CP region is its own **Raft group**: one node leads, and a write counts once a majority has it. Losing a minority of nodes loses no confirmed write. Before answering a read, the leader checks that a majority still follows it, so a cut-off leader cannot return old data.

**Transactions** can span several CP tables. One key is the *primary*, and committing it decides the whole transaction. If the client crashes halfway, the next reader finishes or undoes the rest.

<p align="center">
  <img src="assets/transaction.svg" width="900" alt="A transaction across two tables: the client locks both keys, commits the primary, then commits the other. If it crashes after the primary, the next reader asks the primary and commits the other key.">
</p>

<details>
<summary>The same transaction, message by message</summary>

```mermaid
%%{init: {"theme": "base", "themeVariables": {"actorBkg": "#dbeafe", "actorTextColor": "#1f2937", "actorBorder": "#8fb3e6", "actorLineColor": "#768390", "signalColor": "#768390", "signalTextColor": "#768390", "noteBkgColor": "#e8ecf1", "noteTextColor": "#1f2937", "noteBorderColor": "#a3adba"}}}%%
sequenceDiagram
    participant Cl as Client
    participant Co as Coordinator (client SDK)
    participant P as Primary region (Raft leader)
    participant S as Secondary regions

    Cl->>Co: begin transaction, write keys
    Co->>P: prewrite primary key
    P-->>Co: locked (primary written)
    Co->>S: prewrite secondary keys
    S-->>Co: locked (secondaries written)
    Co->>P: commit primary (linearization point)
    P-->>Co: committed
    Co->>S: finalize secondaries
    S-->>Co: committed
    Co-->>Cl: transaction acknowledged
    Note over Cl,S: A reader hitting a leftover lock asks the primary<br/>for the transaction's fate and rolls the key forward or back.
```

</details>

**Dead nodes are replaced automatically** if the cluster has a spare. This starts after five minutes of silence (`arcux-pd --replace-after <seconds>`).

<p align="center">
  <img src="assets/node-replacement.svg" width="900" alt="Node 3 goes silent and writes continue on the other two voters. The spare joins as a learner, catches up, becomes a voter, and only then is node 3 removed.">
</p>

### AP tables

An AP region has **no leader**. The node that gets the write stamps it with the time, saves it, answers, and then sends copies out. If two writes conflict, the later one wins.

A node that missed a write catches up in two ways:

- **On read:** a read compares the copies, returns the newest value and repairs any old copy it finds.
- **In the background:** nodes regularly compare summaries of their data and send only what differs.

<details>
<summary>An AP write and both repairs, message by message</summary>

```mermaid
%%{init: {"theme": "base", "themeVariables": {"actorBkg": "#d3f0ea", "actorTextColor": "#1f2937", "actorBorder": "#7fc4b6", "actorLineColor": "#768390", "signalColor": "#768390", "signalTextColor": "#768390", "noteBkgColor": "#e8ecf1", "noteTextColor": "#1f2937", "noteBorderColor": "#a3adba"}}}%%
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
    Note over N3: misses the write

    rect rgba(127,196,182,0.14)
    Note over Cl,N3: Convergence, once Node C is back
    Cl->>N3: get(key)
    N3->>N2: read-repair: consult replicas
    N2-->>N3: return LWW winner by HLC
    N3-->>Cl: value (and Node C is repaired)
    end

    rect rgba(127,196,182,0.14)
    Note over N1,N3: Anti-entropy (background)
    N1->>N3: exchange Merkle-tree digests
    N3-->>N1: diverging leaves
    N1--)N3: transfer only the differing entries
    end
```

</details>

<details>
<summary>The CP and AP write paths side by side</summary>

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#e8ecf1", "primaryTextColor": "#1f2937", "primaryBorderColor": "#a3adba", "lineColor": "#768390", "edgeLabelBackground": "#e8ecf1", "clusterBkg": "#80808018", "clusterBorder": "#a3adba", "titleColor": "#768390"}}}%%
flowchart TD
    Cl["Client: put table key value"]

    Cl -->|CP TABLE| RR["Region Router"]
    RR --> RL["Raft Leader"]
    RL --> WAL["Write-Ahead Log"]
    WAL --> MAJ["Replicate: wait for majority"]
    MAJ --> MT1["Apply to Memtable"]
    MT1 --> S1["SUCCESS<br/>commit_ts returned to client"]

    Cl -->|AP TABLE| LN["Local Node (coordinator)"]
    LN --> HLC["Stamp with HLC"]
    HLC --> MT2["Apply to Memtable"]
    MT2 --> S2["SUCCESS<br/>acknowledged immediately, W=1"]
    S2 -.->|async, after success already returned| FO["Fan-out to peer replicas"]

    S1 --> Eng[("Shared Storage Engine<br/>WAL, MVCC, LSM-Tree: the same engine underneath both paths")]
    S2 --> Eng

    classDef cp fill:#dbeafe,stroke:#8fb3e6,color:#1f2937
    classDef ap fill:#d3f0ea,stroke:#7fc4b6,color:#1f2937
    class RR,RL,WAL,MAJ,MT1,S1 cp
    class LN,HLC,MT2,S2,FO ap
```

</details>

## Guarantees

| | CP tables | AP tables |
| --- | --- | --- |
| Consistency | Snapshot isolation | Copies match eventually; the latest write wins |
| Can write when | A majority of nodes is up | Any copy can be reached |
| A confirmed write is saved on | A majority of nodes | One node, then copied |
| Reads come from | A leader confirmed by a majority | Any copy, repaired if old |
| Transactions | Yes, across tables | No, single writes only |

If a CP write cannot be confirmed, the client gets `undetermined`: it may still go through, so read the key back before you retry.

## Read speed

Each data file (SSTable) has a bloom filter, so a read skips files that cannot hold its key. Reads stay fast as files pile up:

| Files | Typical read, before filters | Now |
| ---: | ---: | ---: |
| 7 | 10µs | 4µs |
| 22 | 24µs | 4µs |
| 44 | 45µs | 4µs |
| 74 | 73µs | 5µs |

*Median read of a frequently used key, inside the storage engine only. macOS aarch64, 14 cores, release build, fsync off, 256 KiB memtable, 60,000 records.*

## What it doesn't do yet

| Missing | What that means |
| --- | --- |
| Compaction | Data files are never merged, so disk use grows and range scans slow down. This is the next big step. |
| Cleaning up old versions | Every past version of a key is kept. |
| Serializable isolation | Two CP transactions can each read what the other writes and both commit (write skew). |
| Safe retry of an unconfirmed write | Retrying could apply it twice. |
| Moving data between nodes for balance | Data moves only when a cluster grows or a dead node is replaced. |
| `DROP TABLE`, or changing a table's kind | A table is permanent once created. |
| Cleaning up a replaced node | If it comes back, its old copy stays on its disk. |
| Load limits | A node never turns requests away, however busy it is. |
| SQL | The API is key-value over gRPC. |
| Several datacenters | Timestamps come from one place, so it is built for one datacenter. |

Data folders written before the last key or timestamp format change are refused with a clear error, not migrated.

## The code

| Crate | Role |
| --- | --- |
| [`engine/`](engine/) | Storage: write-ahead log, data files, versions, crash recovery |
| [`raft/`](raft/) | The Raft algorithm, with no networking, so tests are exact |
| [`raft-wal/`](raft-wal/) | Raft's log on disk |
| [`pd/`](pd/) | The Placement Driver |
| [`server/`](server/) | The node: runs CP and AP regions and serves clients |
| [`client/`](client/) | The Rust client library and the `arcux` shell |
| [`rpc/`](rpc/) | The gRPC messages. Fields are only ever added, never renumbered |

<details>
<summary>Where to look inside <code>server/</code></summary>

| File | What it does |
| --- | --- |
| `service.rs` | Handles client requests |
| `cp.rs`, `apply.rs` | CP reads and writes, and applying the Raft log |
| `raft_group.rs`, `multiraft.rs` | Runs one Raft group per region |
| `ap.rs`, `hlc.rs`, `anti_entropy.rs` | AP writes, their clock, and repair |
| `placement.rs`, `pd_link.rs`, `catalog.rs` | Talks to PD and keeps the table list |
| `upreplicate.rs` | Adds and replaces copies |

</details>

```bash
cargo build --workspace
cargo test --workspace                       # takes several minutes
cargo clippy --workspace --all-targets
```

Raft and PD are tested without real clocks or sockets, so any failure can be replayed exactly. The rest is tested with real nodes on real ports.

## License

[MIT](LICENSE)

## Author

Ramkumar M
