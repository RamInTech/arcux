//! Drives one [`RaftNode`] over gRPC.
//!
//! The node fsyncs inside its calls, so a dedicated thread (the actor) owns it and handles one
//! command at a time. A ticker task drives its clock and a sender task ships its messages.
//! Committed entries can be applied again after a restart, so [`ApplyFn`] must be idempotent.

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

/// The leader's proposer gets the result; followers ignore it.
pub type ApplyFn = Arc<dyn Fn(&[u8]) -> Result<(), Error> + Send + Sync>;

/// The state must be durable on return, because the log that could rebuild it is then discarded.
pub type SnapshotFn = Arc<dyn Fn() -> Result<Vec<u8>, Error> + Send + Sync>;

pub type RestoreFn = Arc<dyn Fn(&[u8]) + Send + Sync>;

/// Fewest applied entries before compaction. They must also outweigh the last snapshot, since each
/// one copies the whole region.
const COMPACT_THRESHOLD: u64 = 64;

/// Bounds both a batch and the wait for it.
const MAX_BATCH: usize = 64;

/// Longer than a heartbeat, so a healthy commit never trips it.
const STALL_LOG_TICKS: u32 = 15;

/// After this the caller is told `Undetermined`. Long enough for a slow majority to commit.
const PROPOSAL_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub enum ProposeResult {
    /// Committed on a majority and applied here, with this result.
    Applied(Result<(), Error>),
    /// Never appended, so the caller may safely retry elsewhere.
    NotLeader { leader_hint: Option<u64> },
    /// Appended but not confirmed. It may still commit, so a blind retry could apply it twice.
    Undetermined,
}

/// Reads that arrived together and share one proof that this node still leads.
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

#[derive(Debug, PartialEq, Eq)]
pub enum ReadResult {
    /// Everything committed before the read arrived is applied here, so a local read is
    /// linearizable.
    Ready,
    NotLeader { leader_hint: Option<u64> },
}

enum Cmd {
    Tick,
    Step(Message),
    StepReply(Message, tokio::sync::oneshot::Sender<Option<Message>>),
    /// The guard is held until the entry is settled, even if the caller stops waiting.
    Propose(Vec<u8>, Option<InFlightGuard>, tokio::sync::oneshot::Sender<ProposeResult>),
    ProposeConf(ConfChange, tokio::sync::oneshot::Sender<ProposeResult>),
    ReadIndex(tokio::sync::oneshot::Sender<ReadResult>),
    /// Reports whether the transfer was accepted, not whether it finished.
    TransferLeader(u64, tokio::sync::oneshot::Sender<bool>),
    /// Answers once the log is closed.
    Stop(Option<tokio::sync::oneshot::Sender<()>>),
}

#[derive(Clone)]
struct Observable {
    role: Role,
    leader_id: Option<u64>,
    /// A membership change takes effect when appended, not when committed.
    voters: Vec<u64>,
    learners: Vec<u64>,
    /// `peer id → (match_index, leader last_log_index)`. When equal, the peer holds the whole log.
    progress: BTreeMap<u64, (u64, u64)>,
    /// Members that have missed several heartbeats in a row.
    silent: Vec<u64>,
    last_log_index: u64,
    /// The log index `voters` is committed as of; 0 while a change is uncommitted.
    voters_index: u64,
}

#[derive(Clone)]
pub struct RaftGroup {
    id: u64,
    cmd_tx: smpsc::Sender<Cmd>,
    obs: Arc<Mutex<Observable>>,
    peers: raft_wire::Peers,
}

pub struct GroupOptions {
    pub group_id: u64,
    pub id: u64,
    pub voters: Vec<u64>,
    /// Excludes `id`.
    pub peers: HashMap<u64, String>,
    pub storage: WalStorage,
    pub apply: ApplyFn,
    pub snapshot: SnapshotFn,
    pub restore: RestoreFn,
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

    /// Whether `peer` holds this leader's entire log, so a learner is safe to promote.
    pub fn peer_caught_up(&self, peer: u64) -> bool {
        self.obs
            .lock()
            .unwrap()
            .progress
            .get(&peer)
            .is_some_and(|(matched, last)| matched >= last)
    }

    pub fn peer_silent(&self, peer: u64) -> bool {
        self.obs.lock().unwrap().silent.contains(&peer)
    }

    pub fn last_log_index(&self) -> u64 {
        self.obs.lock().unwrap().last_log_index
    }

    /// The voters and the log index they are committed as of, when this node leads. A follower may
    /// hold a change that never commits.
    pub fn led_voters(&self) -> Option<(Vec<u64>, u64)> {
        let obs = self.obs.lock().unwrap();
        let mut voters = obs.voters.clone();
        voters.sort_unstable();
        (obs.role == Role::Leader).then_some((voters, obs.voters_index))
    }

    pub fn add_peer(&self, peer: u64, address: &str) {
        raft_wire::set_peer(&self.peers, peer, address);
    }

    /// `true` means the transfer was accepted; it completes later, through the target's election.
    pub async fn transfer_leadership(&self, target: u64) -> bool {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.cmd_tx.send(Cmd::TransferLeader(target, tx)).is_err() {
            return false;
        }
        rx.await.unwrap_or(false)
    }

    pub async fn propose(&self, data: Vec<u8>) -> ProposeResult {
        self.propose_guarded(data, None).await
    }

    /// Keeps `guard` until the entry can no longer apply, because the caller may give up earlier.
    pub async fn propose_guarded(&self, data: Vec<u8>, guard: Option<InFlightGuard>) -> ProposeResult {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.cmd_tx.send(Cmd::Propose(data, guard, tx)).is_err() {
            return ProposeResult::NotLeader { leader_hint: None };
        }
        // No answer means the actor stopped, maybe after appending the entry.
        rx.await.unwrap_or(ProposeResult::Undetermined)
    }

    /// Confirm that a linearizable read may be served from local state now.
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

    /// `NotLeader` is also returned when the leader refuses the change, for example because another
    /// one is in flight.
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

    /// Campaign now, skipping the election timeout, for a newly founded region. Always safe: the
    /// core ignores a `TimeoutNow` at term 0 if this replica is a learner or has already seen a
    /// term.
    pub async fn campaign(&self) {
        let msg = Message {
            from: self.id,
            to: self.id,
            term: 0,
            body: MessageBody::TimeoutNow,
        };
        let _ = self.step_reply(msg).await;
    }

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

    /// Without this a "killed" node keeps sending heartbeats and suppresses re-elections.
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

/// Must be called within a tokio runtime.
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

    let tick_tx = cmd_tx.clone();
    tokio::spawn(raft_wire::run_ticker(opts.tick, tick_queued, move || tick_tx.send(Cmd::Tick).is_ok()));

    let feedback = cmd_tx.clone();
    tokio::spawn(raft_wire::run_sender(opts.group_id, peers.clone(), out_rx, move |reply| {
        let _ = feedback.send(Cmd::Step(reply));
    }));

    RaftGroup { id: opts.id, cmd_tx, obs, peers }
}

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

struct Actor {
    node: RaftNode<WalStorage>,
    apply: ApplyFn,
    snapshot: SnapshotFn,
    restore: RestoreFn,
    out_tx: tokio::sync::mpsc::UnboundedSender<Message>,
    tick_queued: raft_wire::TickQueued,
    obs: Arc<Mutex<Observable>>,
    /// Deadlines count ticks, not messages.
    deadline_ticks: u32,
    pending: BTreeMap<u64, Parked>,
    reads: BTreeMap<u64, PendingRead>,
    next_read_ctx: u64,
    was_leader: bool,
    /// These decide when to compact.
    snapshot_bytes: usize,
    applied_bytes: usize,
    log: StateLog,
}

impl Drop for Actor {
    /// A group whose actor has stopped or panicked must not look like a leader.
    fn drop(&mut self) {
        if let Ok(mut obs) = self.obs.lock() {
            obs.role = Role::Follower;
            obs.leader_id = None;
        }
    }
}

impl Actor {
    fn run(mut self, cmd_rx: smpsc::Receiver<Cmd>) {
        // Start from exactly the snapshot, so replaying the log gives the same result as the first
        // time.
        if let Some(snap) = self.node.storage().snapshot() {
            (self.restore)(&snap.data);
            self.snapshot_bytes = snap.data.len();
        }
        let (mut batch, mut waiters) = (Vec::new(), Vec::new());
        let mut read_batch = Vec::new();
        let mut drained = 0;

        loop {
            // While any are waiting, first empty the queue: more may join them. `None` means start
            // now.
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

            // Raft only commits by counting entries of the current term, so a new leader appends a
            // no-op. Without it, a read right after failover could miss acknowledged writes.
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

    /// Panics if the engine fails: skipping the entry would leave this replica different from the
    /// others, while a restart replays it.
    fn apply_committed(&mut self) {
        // A snapshot replaces the log below its index, so load it before the entries above it.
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

    /// Compact once enough entries sit above the last snapshot.
    ///
    /// The first entry, a no-op, is compacted at once, so a restart always begins from a snapshot.
    /// Replaying onto newer state can take a different path.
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

    /// They get `Undetermined`, not `NotLeader`, because the entry is in the log and may still
    /// commit. For the same reason its guard stays.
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

/// Prints elections and stalls for an operator, but only when something changes.
struct StateLog {
    group_id: u64,
    self_id: u64,
    state: (Role, u64, Option<u64>),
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
        // Votes before the role, so "received vote (2/2)" precedes "LEADER".
        let vote = (term, node.voted_for());
        if vote != self.vote {
            if let Some(candidate) = vote.1.filter(|c| *c != self.self_id) {
                self.say(format_args!("voted for node {candidate} in term {term}"));
            }
            self.vote = vote;
        }
        // No role check, because the winning vote makes this node Leader in the same step.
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

    /// Without a majority, writes wait. Log that once, and again when the majority returns.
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

    /// A write whose client gives up is still in the log, so reads must keep waiting for it.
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
