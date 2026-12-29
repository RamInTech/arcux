//! `RaftGroup` drives one [`RaftNode`] over the `tonic` transport.
//!
//! The core is synchronous and fsyncs inside its [`Storage`](arcux_raft::Storage) calls, so it must
//! not run on the tokio reactor. A dedicated OS thread (the actor) owns the node and handles one
//! command at a time:
//!
//! - the **ticker** task sends `Tick` once per heartbeat period;
//! - inbound RPCs arrive as `StepReply`, and the node's reply becomes the RPC response;
//! - the **sender** task ships outbound messages to peers and feeds responses back as `Step`;
//! - committed entries go to the [`ApplyFn`]. They can be applied again after a restart, so
//!   applying must be idempotent;
//! - a `propose` waits until its entry applies, or resolves as `Undetermined`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::Ordering;
use std::sync::mpsc as smpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arcux_engine::Error;
use arcux_pd::raft_wire::{self, is_response};
use arcux_raft::{ConfChange, Config, EntryType, Message, MessageBody, RaftNode, Role, Storage as _};
use arcux_raft_wal::WalStorage;
use arcux_rpc::raft;

use crate::memlock::InFlightGuard;

/// Applies a committed entry's bytes to the state machine. The leader's proposer gets the result,
/// so a Percolator conflict surfaces here as `Err`; followers ignore it.
pub type ApplyFn = Arc<dyn Fn(&[u8]) -> Result<(), Error> + Send + Sync>;

/// Captures this region's committed state as opaque snapshot bytes, for log compaction. The state
/// must be durable on return, because the log that could rebuild it is then discarded.
pub type SnapshotFn = Arc<dyn Fn() -> Result<Vec<u8>, Error> + Send + Sync>;

/// Loads bytes from a [`SnapshotFn`] into the engine when this replica installs a snapshot.
pub type RestoreFn = Arc<dyn Fn(&[u8]) + Send + Sync>;

/// Fewest applied entries above the last snapshot before the log is compacted. The entries must
/// also outweigh that snapshot: each snapshot copies the whole region, so a fixed count alone would
/// make every write slower as the region grows.
const COMPACT_THRESHOLD: u64 = 64;

/// Most commands taken off the queue while proposals wait to be appended together, which also
/// bounds the batch and the wait.
const MAX_BATCH: usize = 64;

/// Ticks a leader may hold uncommittable writes before we log a stall (~0.5s at the default 30ms
/// tick). Longer than a heartbeat, so a healthy commit never trips it.
const STALL_LOG_TICKS: u32 = 15;

/// How long a proposal may stay uncommitted before its caller is told `Undetermined`. Long enough
/// for a slow majority (fsync spikes reach hundreds of ms) to commit.
const PROPOSAL_TIMEOUT: Duration = Duration::from_secs(5);

/// Outcome of a leader `propose`.
#[derive(Debug)]
pub enum ProposeResult {
    /// The entry committed on a majority and was applied here, with this result.
    Applied(Result<(), Error>),
    /// This node is not the leader; `leader_hint` is its best guess at who is. The entry was never
    /// appended, so the caller may safely retry elsewhere.
    NotLeader { leader_hint: Option<u64> },
    /// The entry was appended but not confirmed: the leader stepped down, or [`PROPOSAL_TIMEOUT`]
    /// passed. It may still commit, so a blind retry could apply it twice.
    Undetermined,
}

/// Reads waiting for this leader to prove it still leads. They arrived together and share one proof.
struct PendingRead {
    txs: Vec<tokio::sync::oneshot::Sender<ReadResult>>,
    /// Set once leadership is confirmed. The reads are answered when `last_applied` reaches it.
    index: Option<u64>,
}

impl PendingRead {
    fn fail(self, leader_hint: Option<u64>) {
        for tx in self.txs {
            let _ = tx.send(ReadResult::NotLeader { leader_hint });
        }
    }
}

/// Outcome of [`RaftGroup::read_index`].
#[derive(Debug, PartialEq, Eq)]
pub enum ReadResult {
    /// Leadership is confirmed and everything committed before the read arrived is applied here, so
    /// a local read is linearizable.
    Ready,
    /// Not the leader, or leadership was lost while confirming. Route to `leader_hint`.
    NotLeader { leader_hint: Option<u64> },
}

/// Commands serialized to the actor thread that owns the node.
enum Cmd {
    Tick,
    /// A peer's response, fed back by the sender.
    Step(Message),
    /// An inbound RPC: step it, then return the node's reply.
    StepReply(Message, tokio::sync::oneshot::Sender<Option<Message>>),
    /// Leader only: append a command and answer once it applies. The guard, if any, is held until
    /// the entry is settled, even if the caller stops waiting.
    Propose(Vec<u8>, Option<InFlightGuard>, tokio::sync::oneshot::Sender<ProposeResult>),
    /// Leader only: append a single-server membership change.
    ProposeConf(ConfChange, tokio::sync::oneshot::Sender<ProposeResult>),
    /// Leader only: confirm leadership before a local read.
    ReadIndex(tokio::sync::oneshot::Sender<ReadResult>),
    /// Leader only: hand leadership to a voter. Reports whether the transfer was accepted, not
    /// whether it finished.
    TransferLeader(u64, tokio::sync::oneshot::Sender<bool>),
    /// Stop the actor, which also ends the ticker and sender. Answers, if asked to, once the log is
    /// closed.
    Stop(Option<tokio::sync::oneshot::Sender<()>>),
}

/// The node's last published state, readable without messaging the actor.
#[derive(Clone)]
struct Observable {
    role: Role,
    leader_id: Option<u64>,
    /// Current voters. A membership change takes effect when appended, not when committed.
    voters: Vec<u64>,
    /// Non-voting replicas that are catching up.
    learners: Vec<u64>,
    /// `peer id → (match_index, leader last_log_index)`; empty on non-leaders. When the two are
    /// equal the peer holds the whole log and may be promoted.
    progress: BTreeMap<u64, (u64, u64)>,
    /// Members that have missed several heartbeats in a row; empty on non-leaders.
    silent: Vec<u64>,
    last_log_index: u64,
    /// The log index `voters` is committed as of; 0 while a membership change is uncommitted.
    voters_index: u64,
}

/// A cheap-to-clone handle to a running Raft group.
#[derive(Clone)]
pub struct RaftGroup {
    id: u64,
    cmd_tx: smpsc::Sender<Cmd>,
    obs: Arc<Mutex<Observable>>,
    peers: raft_wire::Peers,
}

/// Configuration to [`start`] a group.
pub struct GroupOptions {
    /// The region id this group replicates. Sent on every RPC so the receiver can route it.
    pub group_id: u64,
    /// This node's id, the same in all of its groups.
    pub id: u64,
    /// All voting members, including `id`.
    pub voters: Vec<u64>,
    /// Peer id → serving address, excluding `id`.
    pub peers: HashMap<u64, String>,
    pub storage: WalStorage,
    pub apply: ApplyFn,
    pub snapshot: SnapshotFn,
    pub restore: RestoreFn,
    /// Logical tick period: one heartbeat per tick, election timeout 10–20 ticks.
    pub tick: Duration,
}

impl RaftGroup {
    pub fn is_leader(&self) -> bool {
        self.obs.lock().unwrap().role == Role::Leader
    }

    pub fn leader_id(&self) -> Option<u64> {
        self.obs.lock().unwrap().leader_id
    }

    pub fn voters(&self) -> Vec<u64> {
        self.obs.lock().unwrap().voters.clone()
    }

    pub fn learners(&self) -> Vec<u64> {
        self.obs.lock().unwrap().learners.clone()
    }

    /// Whether `peer` holds this leader's entire log, which makes a learner safe to promote.
    /// `false` on a non-leader or for an unknown peer.
    pub fn peer_caught_up(&self, peer: u64) -> bool {
        self.obs
            .lock()
            .unwrap()
            .progress
            .get(&peer)
            .is_some_and(|(matched, last)| matched >= last)
    }

    /// Whether this leader has stopped hearing from `peer`. `false` on a non-leader.
    pub fn peer_silent(&self, peer: u64) -> bool {
        self.obs.lock().unwrap().silent.contains(&peer)
    }

    pub fn last_log_index(&self) -> u64 {
        self.obs.lock().unwrap().last_log_index
    }

    /// The voters, sorted, and the log index they are committed as of (0 if they are not), when this
    /// node leads. `None` otherwise: a follower may hold a change that never commits.
    pub fn led_voters(&self) -> Option<(Vec<u64>, u64)> {
        let obs = self.obs.lock().unwrap();
        let mut voters = obs.voters.clone();
        voters.sort_unstable();
        (obs.role == Role::Leader).then_some((voters, obs.voters_index))
    }

    /// Make `peer` reachable at `address`, for a replica that was added or has moved since the group
    /// started.
    pub fn add_peer(&self, peer: u64, address: &str) {
        raft_wire::set_peer(&self.peers, peer, address);
    }

    /// Hand leadership to `target`. `true` means the transfer was accepted; it completes later,
    /// through the target's election. `false` means this node isn't the leader or `target` isn't
    /// another voter.
    pub async fn transfer_leadership(&self, target: u64) -> bool {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.cmd_tx.send(Cmd::TransferLeader(target, tx)).is_err() {
            return false;
        }
        rx.await.unwrap_or(false)
    }

    /// Propose an encoded [`Command`](crate::raft_cmd::Command) and wait for it to apply.
    pub async fn propose(&self, data: Vec<u8>) -> ProposeResult {
        self.propose_guarded(data, None).await
    }

    /// Like [`propose`](Self::propose), keeping `guard` until the entry has applied or can no longer
    /// apply. The caller may give up earlier: its client can disconnect or its deadline can pass.
    pub async fn propose_guarded(&self, data: Vec<u8>, guard: Option<InFlightGuard>) -> ProposeResult {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.cmd_tx.send(Cmd::Propose(data, guard, tx)).is_err() {
            return ProposeResult::NotLeader { leader_hint: None };
        }
        // No answer means the actor stopped, maybe after appending the entry.
        rx.await.unwrap_or(ProposeResult::Undetermined)
    }

    /// Confirm that a linearizable read may be served from local state now. Waits for a majority to
    /// acknowledge a heartbeat sent after this call, and for prior commits to apply here.
    ///
    /// [`is_leader`](Self::is_leader) is not enough: a leader cut off from the cluster still
    /// believes it leads and would serve stale data.
    pub async fn read_index(&self) -> ReadResult {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.cmd_tx.send(Cmd::ReadIndex(tx)).is_err() {
            return ReadResult::NotLeader { leader_hint: None };
        }
        rx.await.unwrap_or(ReadResult::NotLeader { leader_hint: None })
    }

    /// Propose a single-server membership change and wait for it to commit. A new replica catches
    /// up afterwards. `NotLeader` is also returned when the leader refuses the change, for example
    /// because another one is in flight.
    pub async fn propose_conf_change(&self, cc: ConfChange) -> ProposeResult {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.cmd_tx.send(Cmd::ProposeConf(cc, tx)).is_err() {
            return ProposeResult::NotLeader { leader_hint: None };
        }
        // No answer means the actor stopped, maybe after appending the entry.
        rx.await.unwrap_or(ProposeResult::Undetermined)
    }

    pub async fn handle_request_vote(
        &self,
        req: raft::RequestVoteRequest,
    ) -> raft::RequestVoteResponse {
        let msg = raft_wire::vote_request_to_msg(&req, self.id);
        raft_wire::vote_response(self.step_reply(msg).await.as_ref())
    }

    pub async fn handle_append_entries(
        &self,
        req: raft::AppendEntriesRequest,
    ) -> raft::AppendEntriesResponse {
        let msg = raft_wire::append_request_to_msg(&req, self.id);
        raft_wire::append_response(self.step_reply(msg).await.as_ref())
    }

    pub async fn handle_install_snapshot(
        &self,
        req: raft::InstallSnapshotRequest,
    ) -> raft::InstallSnapshotResponse {
        let msg = raft_wire::install_snapshot_request_to_msg(&req, self.id);
        raft_wire::install_snapshot_response(self.step_reply(msg).await.as_ref())
    }

    /// Campaign now, skipping the election timeout.
    ///
    /// A newly founded region has no competing candidate, so waiting would only delay its first
    /// write by 300–600ms. This steps a `TimeoutNow` at term 0, which the core ignores if this
    /// replica is a learner or has already seen a term. It is therefore always safe to call.
    pub async fn campaign(&self) {
        let msg = Message {
            from: self.id,
            to: self.id,
            term: 0,
            body: MessageBody::TimeoutNow,
        };
        let _ = self.step_reply(msg).await;
    }

    /// Serve an inbound `TimeoutNow` (leadership transfer): this node campaigns immediately.
    pub async fn handle_timeout_now(&self, req: raft::TimeoutNowRequest) {
        let msg = raft_wire::timeout_now_request_to_msg(&req, self.id);
        let _ = self.step_reply(msg).await;
    }

    async fn step_reply(&self, msg: Message) -> Option<Message> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.cmd_tx.send(Cmd::StepReply(msg, tx)).is_err() {
            return None;
        }
        rx.await.ok().flatten()
    }

    /// Stop the group: its actor, ticker and sender. Without this a "killed" node keeps sending
    /// heartbeats and suppresses the re-election that should follow.
    pub fn shutdown(&self) {
        let _ = self.cmd_tx.send(Cmd::Stop(None));
    }

    /// Stop the group and wait until its log is closed, so that it can be opened again.
    pub async fn stop(&self) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.cmd_tx.send(Cmd::Stop(Some(tx))).is_ok() {
            let _ = rx.await;
        }
    }
}

/// Start the actor thread, ticker and sender. Must be called within a tokio runtime.
pub fn start(opts: GroupOptions) -> RaftGroup {
    let (cmd_tx, cmd_rx) = smpsc::channel::<Cmd>();
    let (out_tx, out_rx) = tokio::sync::mpsc::unbounded_channel::<Message>();
    let obs = Arc::new(Mutex::new(Observable {
        role: Role::Follower,
        leader_id: None,
        voters: Vec::new(),
        learners: Vec::new(),
        progress: BTreeMap::new(),
        silent: Vec::new(),
        // Not known until the actor publishes.
        last_log_index: u64::MAX,
        voters_index: 0,
    }));

    let peers = raft_wire::Peers::default();
    for (peer, address) in &opts.peers {
        raft_wire::set_peer(&peers, *peer, address);
    }

    let tick_queued = raft_wire::TickQueued::default();
    // The actor thread owns the node, so its blocking fsyncs stay off the reactor.
    let node = RaftNode::new(Config::new(opts.id, opts.voters), opts.storage);
    let actor = Actor {
        log: StateLog::new(opts.group_id, opts.id, &node),
        node,
        apply: opts.apply,
        snapshot: opts.snapshot,
        restore: opts.restore,
        out_tx,
        tick_queued: tick_queued.clone(),
        obs: obs.clone(),
        deadline_ticks: (PROPOSAL_TIMEOUT.as_millis() / opts.tick.as_millis().max(1)) as u32,
        pending: BTreeMap::new(),
        reads: BTreeMap::new(),
        next_read_ctx: 0,
        was_leader: false,
        snapshot_bytes: 0,
        applied_bytes: 0,
    };
    std::thread::Builder::new()
        .name(format!("raft-{}", opts.id))
        .spawn(move || actor.run(cmd_rx))
        .expect("spawn raft actor thread");

    // Ticker: stops when the actor is gone (send fails).
    let tick_tx = cmd_tx.clone();
    tokio::spawn(raft_wire::run_ticker(opts.tick, tick_queued, move || tick_tx.send(Cmd::Tick).is_ok()));

    let feedback = cmd_tx.clone();
    tokio::spawn(raft_wire::run_sender(opts.group_id, peers.clone(), out_rx, move |reply| {
        let _ = feedback.send(Cmd::Step(reply));
    }));

    RaftGroup { id: opts.id, cmd_tx, obs, peers }
}

/// A proposal in the log, waiting to apply.
struct Parked {
    /// `None` once the caller was told `Undetermined`.
    tx: Option<tokio::sync::oneshot::Sender<ProposeResult>>,
    ticks: u32,
    guard: Option<InFlightGuard>,
}

impl Parked {
    fn new(tx: tokio::sync::oneshot::Sender<ProposeResult>, guard: Option<InFlightGuard>) -> Parked {
        Parked { tx: Some(tx), ticks: 0, guard }
    }

    fn answer(&mut self, result: ProposeResult) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(result);
        }
    }
}

/// Owns the node. Runs one command at a time, then handles its effects.
struct Actor {
    node: RaftNode<WalStorage>,
    apply: ApplyFn,
    snapshot: SnapshotFn,
    restore: RestoreFn,
    out_tx: tokio::sync::mpsc::UnboundedSender<Message>,
    tick_queued: raft_wire::TickQueued,
    obs: Arc<Mutex<Observable>>,
    /// [`PROPOSAL_TIMEOUT`] in ticks. Deadlines count ticks, not messages.
    deadline_ticks: u32,
    /// By log index.
    pending: BTreeMap<u64, Parked>,
    /// Reads awaiting leadership confirmation, by the ctx handed to the core.
    reads: BTreeMap<u64, PendingRead>,
    next_read_ctx: u64,
    was_leader: bool,
    /// Bytes in the last snapshot, and in the entries applied since. They decide when to compact.
    snapshot_bytes: usize,
    applied_bytes: usize,
    log: StateLog,
}

impl Drop for Actor {
    /// A group whose actor has stopped, or panicked on a disk failure, must not look like a leader.
    fn drop(&mut self) {
        if let Ok(mut obs) = self.obs.lock() {
            obs.role = Role::Follower;
            obs.leader_id = None;
        }
    }
}

impl Actor {
    fn run(mut self, cmd_rx: smpsc::Receiver<Cmd>) {
        // The engine may lag the snapshot (a crash before `restore`) or be ahead of it. Start from
        // exactly the snapshot, so replaying the log gives the same result as the first time.
        if let Some(snap) = self.node.storage().snapshot() {
            (self.restore)(&snap.data);
            self.snapshot_bytes = snap.data.len();
        }
        // Proposals waiting to be appended together, reads waiting to share one confirmation round,
        // and commands taken since the first of them.
        let (mut batch, mut waiters) = (Vec::new(), Vec::new());
        let mut read_batch = Vec::new();
        let mut drained = 0;

        loop {
            // With any of those waiting, first empty the queue: more may join them, and other
            // commands are cheap next to an fsync or a round trip. `None` means start them now.
            let waiting = !(batch.is_empty() && read_batch.is_empty());
            let cmd = if !waiting {
                match cmd_rx.recv() {
                    Ok(cmd) => Some(cmd),
                    Err(_) => break,
                }
            } else if drained < MAX_BATCH {
                cmd_rx.try_recv().ok()
            } else {
                None
            };
            // Set for a StepReply: the peer to answer and the channel to answer on.
            let mut reply = None;
            let ticked = matches!(cmd, Some(Cmd::Tick));

            if waiting {
                drained += 1;
            }
            match cmd {
                Some(Cmd::Tick) => {
                    self.tick_queued.store(false, Ordering::Release);
                    self.node.tick();
                }
                Some(Cmd::Step(m)) => self.node.step(m),
                Some(Cmd::StepReply(m, tx)) => {
                    reply = Some((m.from, tx));
                    self.node.step(m);
                }
                Some(Cmd::ReadIndex(tx)) => {
                    read_batch.push(tx);
                    continue;
                }
                Some(Cmd::Propose(data, guard, tx)) => {
                    batch.push(data);
                    waiters.push(Parked::new(tx, guard));
                    continue;
                }
                None => {
                    drained = 0;
                    self.start_reads(std::mem::take(&mut read_batch));
                    self.append(std::mem::take(&mut batch), std::mem::take(&mut waiters));
                }
                Some(Cmd::ProposeConf(cc, tx)) => {
                    let mut parked = Parked::new(tx, None);
                    match self.node.propose_conf_change(cc) {
                        Ok(index) => {
                            self.pending.insert(index, parked);
                        }
                        Err(_) => parked.answer(self.not_leader()),
                    }
                }
                Some(Cmd::TransferLeader(target, tx)) => {
                    let accepted = self.node.transfer_leadership(target).is_ok();
                    if accepted {
                        self.log.say(format_args!("transferring leadership to node {target}"));
                    }
                    let _ = tx.send(accepted);
                }
                Some(Cmd::Stop(done)) => {
                    drop(self);
                    if let Some(tx) = done {
                        let _ = tx.send(());
                    }
                    return;
                }
            }

            // A new leader appends an empty no-op. Raft only commits by counting entries of the
            // current term (the Figure-8 rule), so earlier entries stay unapplied until this one
            // commits. Without it, a read right after failover could miss acknowledged writes.
            let is_leader = self.node.is_leader();
            if is_leader && !self.was_leader {
                let _ = self.node.propose(Vec::new());
            }
            self.was_leader = is_leader;

            self.log.transitions(&self.node);
            self.send_messages(reply);
            // The messages are on their way, so this fsync overlaps with the followers' own.
            self.node.sync();
            self.apply_committed();
            self.maybe_compact();
            self.answer_reads();
            self.settle_pending(ticked);
            if ticked {
                let waiting = self.pending.values().any(|p| p.tx.is_some());
                self.log.stall(&self.node, waiting);
            }
            self.publish();
        }
    }

    fn not_leader(&self) -> ProposeResult {
        ProposeResult::NotLeader { leader_hint: self.node.leader_id() }
    }

    fn start_reads(&mut self, txs: Vec<tokio::sync::oneshot::Sender<ReadResult>>) {
        if txs.is_empty() {
            return;
        }
        let read = PendingRead { txs, index: None };
        self.next_read_ctx += 1;
        if self.node.read_index(self.next_read_ctx).is_ok() {
            self.reads.insert(self.next_read_ctx, read);
        } else {
            read.fail(self.node.leader_id());
        }
    }

    fn append(&mut self, batch: Vec<Vec<u8>>, waiters: Vec<Parked>) {
        if batch.is_empty() {
            return;
        }
        match self.node.propose_batch(batch) {
            Ok(first) => self.pending.extend((first..).zip(waiters)),
            Err(_) => {
                for mut parked in waiters {
                    parked.answer(self.not_leader());
                }
            }
        }
    }

    /// Send the node's messages. The reply, if one is wanted, goes back to the waiting RPC.
    fn send_messages(&mut self, mut reply: Option<(u64, tokio::sync::oneshot::Sender<Option<Message>>)>) {
        for m in self.node.take_messages() {
            match reply.take_if(|(from, _)| m.to == *from && is_response(&m.body)) {
                Some((_, tx)) => {
                    let _ = tx.send(Some(m));
                }
                None => {
                    let _ = self.out_tx.send(m);
                }
            }
        }
        if let Some((_, tx)) = reply {
            let _ = tx.send(None); // the core produced no reply
        }
    }

    /// Apply committed entries in order and answer their proposers.
    ///
    /// Panics if the engine fails. Skipping the entry would leave this replica different from the
    /// others; stopping lets one of them take over, and a restart replays it.
    fn apply_committed(&mut self) {
        // An installed snapshot replaces the log below its index, so load it before the entries
        // above it.
        if let Some((_index, data)) = self.node.take_snapshot() {
            (self.restore)(&data);
            (self.snapshot_bytes, self.applied_bytes) = (data.len(), 0);
        }
        for e in self.node.take_committed() {
            self.applied_bytes += e.data.len();
            // The core already applied a membership change, and its `data` is not a command.
            let outcome =
                if e.entry_type == EntryType::ConfChange { Ok(()) } else { (self.apply)(&e.data) };
            if let Err(e @ (Error::Io(_) | Error::Corruption(_))) = &outcome {
                self.log.say(format_args!("stopping: a committed entry could not be applied: {e}"));
                panic!("apply failed: {e}");
            }
            if let Some(mut parked) = self.pending.remove(&e.index) {
                parked.answer(ProposeResult::Applied(outcome));
            }
        }
    }

    /// Compact once enough entries sit above the last snapshot. Every replica does this for its own
    /// log; only a leader ships the snapshot, to a follower too far behind to append to.
    ///
    /// The first entry is a leader's no-op, and is compacted at once. A restart then always begins
    /// from a snapshot, because replaying onto newer state can take a different path: a prewrite
    /// that once met a lock may no longer find it.
    fn maybe_compact(&mut self) {
        let index = self.node.last_applied();
        let entries = (index + 1).saturating_sub(self.node.first_index());
        let first = self.node.first_index() == 1 && entries > 0;
        if !first && (entries < COMPACT_THRESHOLD || self.applied_bytes < self.snapshot_bytes) {
            return;
        }
        match (self.snapshot)() {
            Ok(bytes) => {
                (self.snapshot_bytes, self.applied_bytes) = (bytes.len(), 0);
                self.node.compact(index, bytes);
            }
            Err(e) => self.log.say(format_args!("snapshot failed, keeping the log: {e}")),
        }
    }

    /// Answer each confirmed read once its index has been applied here.
    fn answer_reads(&mut self) {
        for (ctx, index) in self.node.take_read_states() {
            if let Some(read) = self.reads.get_mut(&ctx) {
                read.index = Some(index);
            }
        }
        let applied = self.node.last_applied();
        self.reads.retain(|_, read| match read.index {
            Some(index) if index <= applied => {
                for tx in read.txs.drain(..) {
                    let _ = tx.send(ReadResult::Ready);
                }
                false
            }
            _ => true,
        });
        if !self.node.is_leader() {
            for (_, read) in std::mem::take(&mut self.reads) {
                read.fail(self.node.leader_id());
            }
        }
    }

    /// Release proposers who can no longer count on an answer: leadership was lost, or the deadline
    /// passed. They get `Undetermined`, not `NotLeader`, because the entry is in the log and may
    /// still commit. For the same reason its guard stays until the entry applies or is replaced.
    fn settle_pending(&mut self, ticked: bool) {
        let is_leader = self.node.is_leader();
        for parked in self.pending.values_mut() {
            parked.ticks += u32::from(ticked);
            if !is_leader || parked.ticks >= self.deadline_ticks {
                parked.answer(ProposeResult::Undetermined);
            }
        }
        let live = self.node.last_applied() + 1..=self.node.last_log_index();
        self.pending.retain(|index, p| p.tx.is_some() || (p.guard.is_some() && live.contains(index)));
    }

    fn publish(&self) {
        // Replication progress decides when a learner may be promoted.
        let mut progress = BTreeMap::new();
        let mut silent = Vec::new();
        if self.node.is_leader() {
            for p in self.node.voters().iter().chain(self.node.learners().iter()) {
                if let Some(pr) = self.node.progress(*p) {
                    progress.insert(*p, pr);
                }
                if self.node.is_silent(*p) {
                    silent.push(*p);
                }
            }
        }
        *self.obs.lock().unwrap() = Observable {
            role: self.node.role(),
            leader_id: self.node.leader_id(),
            voters: self.node.voters().to_vec(),
            learners: self.node.learners().to_vec(),
            progress,
            silent,
            last_log_index: self.node.last_log_index(),
            voters_index: if self.node.conf_committed() { self.node.commit_index() } else { 0 },
        };
    }
}

/// Prints elections and stalls for an operator watching the terminal. It remembers what it last
/// printed, so only changes are announced.
struct StateLog {
    group_id: u64,
    self_id: u64,
    state: (Role, u64, Option<u64>),
    /// The term matters: voting for the same candidate in a later term is a new vote.
    vote: (u64, Option<u64>),
    votes: BTreeSet<u64>,
    stall_ticks: u32,
    stalled: bool,
}

impl StateLog {
    fn new(group_id: u64, self_id: u64, node: &RaftNode<WalStorage>) -> StateLog {
        StateLog {
            group_id,
            self_id,
            state: (node.role(), node.current_term(), node.leader_id()),
            vote: (node.current_term(), node.voted_for()),
            votes: node.votes().into_iter().collect(),
            stall_ticks: 0,
            stalled: false,
        }
    }

    fn say(&self, what: std::fmt::Arguments) {
        eprintln!("[raft region {}] node {}: {what}", self.group_id, self.self_id);
    }

    fn transitions(&mut self, node: &RaftNode<WalStorage>) {
        let term = node.current_term();
        // Votes come before the role, so "received vote (2/2)" precedes "LEADER". A vote for itself
        // is already implied by the CANDIDATE line.
        let vote = (term, node.voted_for());
        if vote != self.vote {
            if let Some(candidate) = vote.1.filter(|c| *c != self.self_id) {
                self.say(format_args!("voted for node {candidate} in term {term}"));
            }
            self.vote = vote;
        }
        // There is no role check, because the winning vote makes this node Leader in the same step.
        let votes: BTreeSet<u64> = node.votes().into_iter().collect();
        if votes != self.votes {
            let majority = node.voters().len() / 2 + 1;
            for granter in votes.difference(&self.votes).filter(|g| **g != self.self_id) {
                let count = votes.len();
                self.say(format_args!(
                    "received vote from node {granter} ({count}/{majority} for term {term})"
                ));
            }
            self.votes = votes;
        }

        let state = (node.role(), term, node.leader_id());
        if state != self.state {
            match state {
                (Role::Candidate, ..) => {
                    self.say(format_args!("CANDIDATE — started an election for term {term}"))
                }
                (Role::Leader, ..) => {
                    self.say(format_args!("LEADER    — won term {term}, now serving writes"))
                }
                (Role::Follower, _, Some(l)) => {
                    self.say(format_args!("FOLLOWER  — following node {l} in term {term}"))
                }
                (Role::Follower, _, None) => {
                    self.say(format_args!("FOLLOWER  — term {term}, no leader yet"))
                }
            }
            self.state = state;
        }
    }

    /// Without a majority, a leader's writes stay uncommitted and callers wait. Log that once, and
    /// again when the majority returns. Called once per tick.
    fn stall(&mut self, node: &RaftNode<WalStorage>, callers_waiting: bool) {
        let uncommitted = node.last_log_index().saturating_sub(node.commit_index());
        if node.is_leader() && callers_waiting && uncommitted > 0 {
            self.stall_ticks += 1;
            if self.stall_ticks >= STALL_LOG_TICKS && !self.stalled {
                let voters = node.voters().len();
                self.say(format_args!(
                    "LEADER cannot commit — waiting for majority ({} of {voters} voters needed; \
                     {uncommitted} write(s) parked in term {})",
                    voters / 2 + 1,
                    node.current_term(),
                ));
                self.stalled = true;
            }
            return;
        }
        if self.stalled {
            self.say(format_args!("majority restored — committing parked writes"));
        }
        self.stall_ticks = 0;
        self.stalled = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memlock::InFlight;

    /// A write whose client gives up is still in the log. Reads must keep waiting for it, or a
    /// transaction could miss it and then overwrite it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_abandoned_write_still_blocks_reads_until_it_applies() {
        let dir = tempfile::tempdir().unwrap();
        let (release, gate) = smpsc::channel::<()>();
        let gate = Mutex::new(gate);
        let group = start(GroupOptions {
            group_id: 1,
            id: 1,
            voters: vec![1],
            peers: HashMap::new(),
            storage: WalStorage::open(dir.path()).unwrap(),
            // The leader's no-op is empty; hold back the write itself.
            apply: Arc::new(move |data| {
                if !data.is_empty() {
                    let _ = gate.lock().unwrap().recv();
                }
                Ok(())
            }),
            snapshot: Arc::new(|| Ok(Vec::new())),
            restore: Arc::new(|_| {}),
            tick: Duration::from_millis(10),
        });
        group.campaign().await;
        assert_eq!(group.read_index().await, ReadResult::Ready);

        let in_flight = InFlight::new();
        let guard = in_flight.register(b"k".to_vec(), 5);
        let write = group.propose_guarded(b"write".to_vec(), Some(guard));
        assert!(tokio::time::timeout(Duration::from_millis(100), write).await.is_err(), "gave up");
        assert!(in_flight.blocks_read(b"k", b"l", 9), "not applied yet");

        release.send(()).unwrap();
        assert_eq!(group.read_index().await, ReadResult::Ready);
        assert!(!in_flight.blocks_read(b"k", b"l", 9), "applied");
        group.shutdown();
    }
}
