//! `PdGroup` drives PD's single [`PdReplica`] over the real `tonic` transport.
//!
//! It has the same actor shape as the data node's `server/src/raft_group.rs`. A dedicated thread
//! owns the synchronous replica and takes every command from one channel. A ticker task drives the
//! logical clock. A sender task ships messages to peers and feeds their replies back.
//!
//! Routing reads bypass the actor and use the shared [`PdFsm`] directly.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::mpsc as smpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arcux_raft::Message;
use arcux_raft_wal::WalStorage;
use arcux_rpc::raft;

use crate::raft_wire::{self, is_response, PD_GROUP_ID};
use crate::cluster::Heard;
use crate::region::{table_prefix, TableId};
use crate::{PdCmd, PdFsm, PdReplica, Regime, ReplicaSet};

/// Logical tick period. The election timeout is 10 to 20 ticks (see [`arcux_raft::Config`]), so
/// followers campaign 0.5 to 1 s after a leader goes silent.
pub const TICK: Duration = Duration::from_millis(50);

/// Commands serialized to the actor thread that owns the replica.
enum Cmd {
    Tick,
    /// A peer's response, fed back by the sender.
    Step(Message),
    /// An inbound RPC: step it, then return the replica's reply message.
    StepReply(Message, tokio::sync::oneshot::Sender<Option<Message>>),
    /// See [`PdGroup::heartbeat`].
    Heartbeat {
        node_id: u64,
        address: String,
        regions: Vec<ReplicaSet>,
        now: u64,
        store_id: String,
        reply: tokio::sync::oneshot::Sender<Option<(Vec<ReplicaSet>, u64)>>,
    },
    /// See [`PdGroup::alloc_ts`].
    AllocTs { count: u64, reply: tokio::sync::oneshot::Sender<Option<(u64, u64)>> },
    /// See [`PdGroup::declare_table`].
    DeclareTable {
        name: String,
        regime: Regime,
        reply: tokio::sync::oneshot::Sender<Option<(TableId, ReplicaSet, u64)>>,
    },
    /// See [`PdGroup::mark`].
    Mark(Heard),
    Stop,
}

/// A parked heartbeat: the node whose assignment to return, and where to send it on commit.
type PendingHeartbeat = (u64, tokio::sync::oneshot::Sender<Option<(Vec<ReplicaSet>, u64)>>);
/// A parked allocation: the count requested, and where to send `(first, count)` on commit.
type PendingAllocTs = (u64, tokio::sync::oneshot::Sender<Option<(u64, u64)>>);
/// A parked declaration: the table's name and where to send the result. It holds the name because
/// the id, and so the key range, is only allocated when the entry applies.
type PendingDeclare = (String, tokio::sync::oneshot::Sender<Option<(TableId, ReplicaSet, u64)>>);

/// Leadership, readable without messaging the actor.
struct Observable {
    is_leader: bool,
    leader_id: Option<u64>,
}

/// A handle to the running PD Raft group. Cheap to clone.
#[derive(Clone)]
pub struct PdGroup {
    self_id: u64,
    cmd_tx: smpsc::Sender<Cmd>,
    fsm: Arc<PdFsm>,
    obs: Arc<Mutex<Observable>>,
    /// Serving address of every voter, including self. Used for the leader-redirect hint.
    addrs: HashMap<u64, String>,
}

/// Configuration to [`start`] a PD group.
pub struct PdGroupOptions {
    pub id: u64,
    /// All voting members, including `id`.
    pub voters: Vec<u64>,
    /// Every voter's serving address, including this node's own.
    pub addrs: HashMap<u64, String>,
    /// This replica's durable Raft log. The caller opens it, so a failure surfaces at startup and
    /// not inside the actor.
    pub storage: WalStorage,
}

impl PdGroup {
    pub fn is_leader(&self) -> bool {
        self.obs.lock().unwrap().is_leader
    }

    pub fn leader_id(&self) -> Option<u64> {
        self.obs.lock().unwrap().leader_id
    }

    /// The current leader's PD address, if known.
    pub fn leader_addr(&self) -> Option<String> {
        self.leader_id().and_then(|id| self.addrs.get(&id).cloned())
    }

    /// The shared state machine, for reads that skip the actor.
    pub fn fsm(&self) -> &Arc<PdFsm> {
        &self.fsm
    }

    /// Record a data node's heartbeat through Raft. Once committed, returns its assignment and the
    /// catalog version of that same moment: a node paired with a newer version would skip the change.
    /// `None` if this node is not the leader or lost leadership first, in which case the entry may
    /// still commit.
    pub async fn heartbeat(
        &self,
        node_id: u64,
        address: String,
        regions: Vec<ReplicaSet>,
        now: u64,
        store_id: String,
    ) -> Option<(Vec<ReplicaSet>, u64)> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let cmd = Cmd::Heartbeat { node_id, address, regions, now, store_id, reply: tx };
        if self.cmd_tx.send(cmd).is_err() {
            return None;
        }
        rx.await.ok().flatten()
    }

    /// Lower a node's health through Raft, without waiting. The failure detector repeats a mark that
    /// is lost.
    pub fn mark(&self, heard: Heard) {
        let _ = self.cmd_tx.send(Cmd::Mark(heard));
    }

    /// Declare a table through Raft. Returns its id, its region and the resulting catalog version.
    /// `None` if this node is not the leader or lost leadership first, in which case the entry may
    /// still commit; re-declaring the same name is safe.
    pub async fn declare_table(
        &self,
        name: String,
        regime: Regime,
    ) -> Option<(TableId, ReplicaSet, u64)> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.cmd_tx.send(Cmd::DeclareTable { name, regime, reply: tx }).is_err() {
            return None;
        }
        rx.await.ok().flatten()
    }

    /// Allocate timestamps `[first, first + count)`, returned as `(first, count)`. `None` if this
    /// node cannot serve them, normally because it is not the leader.
    pub async fn alloc_ts(&self, count: u64) -> Option<(u64, u64)> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.cmd_tx.send(Cmd::AllocTs { count: count.max(1), reply: tx }).is_err() {
            return None;
        }
        rx.await.ok().flatten()
    }

    pub async fn handle_request_vote(
        &self,
        req: raft::RequestVoteRequest,
    ) -> raft::RequestVoteResponse {
        let msg = raft_wire::vote_request_to_msg(&req, self.self_id);
        raft_wire::vote_response(self.step_reply(msg).await.as_ref())
    }

    pub async fn handle_append_entries(
        &self,
        req: raft::AppendEntriesRequest,
    ) -> raft::AppendEntriesResponse {
        let msg = raft_wire::append_request_to_msg(&req, self.self_id);
        raft_wire::append_response(self.step_reply(msg).await.as_ref())
    }

    pub async fn handle_install_snapshot(
        &self,
        req: raft::InstallSnapshotRequest,
    ) -> raft::InstallSnapshotResponse {
        let msg = raft_wire::install_snapshot_request_to_msg(&req, self.self_id);
        raft_wire::install_snapshot_response(self.step_reply(msg).await.as_ref())
    }

    /// Serve an inbound `TimeoutNow` (leadership transfer): the node campaigns immediately.
    pub async fn handle_timeout_now(&self, req: raft::TimeoutNowRequest) {
        let msg = raft_wire::timeout_now_request_to_msg(&req, self.self_id);
        let _ = self.step_reply(msg).await;
    }

    async fn step_reply(&self, msg: Message) -> Option<Message> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.cmd_tx.send(Cmd::StepReply(msg, tx)).is_err() {
            return None;
        }
        rx.await.ok().flatten()
    }

    /// Stop the actor, which also ends the ticker and sender.
    pub fn shutdown(&self) {
        let _ = self.cmd_tx.send(Cmd::Stop);
    }
}

/// Start the actor thread, ticker and sender. Must be called within a tokio runtime.
pub fn start(opts: PdGroupOptions) -> PdGroup {
    let (cmd_tx, cmd_rx) = smpsc::channel::<Cmd>();
    let (out_tx, out_rx) = tokio::sync::mpsc::unbounded_channel::<Message>();
    let obs = Arc::new(Mutex::new(Observable { is_leader: false, leader_id: None }));

    let replica = PdReplica::with_storage(opts.id, opts.voters.clone(), opts.storage);
    let fsm = replica.fsm().clone();

    let peers = raft_wire::Peers::default();
    for (peer, address) in opts.addrs.iter().filter(|(peer, _)| **peer != opts.id) {
        raft_wire::set_peer(&peers, *peer, address);
    }

    let self_id = opts.id;
    let obs_actor = obs.clone();
    let tick_queued = raft_wire::TickQueued::default();
    let queued = tick_queued.clone();
    std::thread::Builder::new()
        .name(format!("pd-raft-{self_id}"))
        .spawn(move || run_actor(replica, self_id, cmd_rx, out_tx, obs_actor, queued))
        .expect("spawn pd raft actor thread");

    // Ticker. Stops when the actor is gone.
    let tick_tx = cmd_tx.clone();
    tokio::spawn(raft_wire::run_ticker(TICK, tick_queued, move || tick_tx.send(Cmd::Tick).is_ok()));

    let feedback = cmd_tx.clone();
    tokio::spawn(raft_wire::run_sender(PD_GROUP_ID, peers, out_rx, move |reply| {
        let _ = feedback.send(Cmd::Step(reply));
    }));

    PdGroup { self_id, cmd_tx, fsm, obs, addrs: opts.addrs }
}

/// The actor loop: process one command, drain its effects, resolve proposals that just committed,
/// and publish the observable state.
fn run_actor(
    mut replica: PdReplica<WalStorage>,
    self_id: u64,
    cmd_rx: smpsc::Receiver<Cmd>,
    out_tx: tokio::sync::mpsc::UnboundedSender<Message>,
    obs: Arc<Mutex<Observable>>,
    tick_queued: raft_wire::TickQueued,
) {
    // Proposals parked on the log index that resolves them.
    let mut pending_hb: BTreeMap<u64, PendingHeartbeat> = BTreeMap::new();
    let mut pending_decl: BTreeMap<u64, PendingDeclare> = BTreeMap::new();
    let mut pending_ts: BTreeMap<u64, PendingAllocTs> = BTreeMap::new();
    // Allocations waiting for a majority to confirm this node still leads, by confirmation number.
    let mut unconfirmed_ts: BTreeMap<u64, PendingAllocTs> = BTreeMap::new();
    let mut next_confirmation = 0u64;
    let (mut last_leader, mut last_term) = (replica.leader_id(), replica.current_term());

    while let Ok(cmd) = cmd_rx.recv() {
        let mut reply: Option<(u64, tokio::sync::oneshot::Sender<Option<Message>>)> = None;

        match cmd {
            Cmd::Tick => {
                tick_queued.store(false, Ordering::Release);
                replica.tick();
            }
            Cmd::Step(m) => replica.step(m),
            Cmd::StepReply(m, tx) => {
                let from = m.from;
                replica.step(m);
                reply = Some((from, tx));
            }
            Cmd::Heartbeat { node_id, address, regions, now, store_id, reply: tx } => {
                if !replica.is_leader() {
                    let _ = tx.send(None);
                } else {
                    let cmd = PdCmd::Heartbeat { node_id, address, regions, now, store_id };
                    match replica.propose(&cmd) {
                        Ok(index) => {
                            pending_hb.insert(index, (node_id, tx));
                        }
                        Err(_) => {
                            let _ = tx.send(None);
                        }
                    }
                }
            }
            Cmd::DeclareTable { name, regime, reply: tx } => {
                if !replica.is_leader() {
                    let _ = tx.send(None);
                } else {
                    let parked = name.clone();
                    match replica.propose(&PdCmd::DeclareTable { name, regime }) {
                        Ok(index) => {
                            pending_decl.insert(index, (parked, tx));
                        }
                        Err(_) => {
                            let _ = tx.send(None);
                        }
                    }
                }
            }
            Cmd::AllocTs { count, reply: tx } => {
                // A leader that was replaced without knowing it would issue timestamps below ones
                // already used, so ask a majority first.
                next_confirmation += 1;
                match replica.confirm_leadership(next_confirmation) {
                    Ok(()) => {
                        unconfirmed_ts.insert(next_confirmation, (count, tx));
                    }
                    Err(_) => {
                        let _ = tx.send(None);
                    }
                }
            }
            Cmd::Mark(heard) => {
                let _ = replica.propose(&PdCmd::Mark(heard));
            }
            Cmd::Stop => break,
        }

        let mut ready = replica.ready();

        let mut reserved = false;
        for id in std::mem::take(&mut ready.confirmed) {
            let Some((count, tx)) = unconfirmed_ts.remove(&id) else { continue };
            if let Some(first) = replica.hand_out(count) {
                let _ = tx.send(Some((first, count)));
                continue;
            }
            // Window exhausted: raise the high-water through Raft, and serve once it commits.
            match replica.propose(&replica.reserve_ts_cmd(count)) {
                Ok(index) => {
                    pending_ts.insert(index, (count, tx));
                    reserved = true;
                }
                Err(_) => {
                    let _ = tx.send(None);
                }
            }
        }
        if reserved {
            let more = replica.ready();
            ready.messages.extend(more.messages);
            ready.committed.extend(more.committed);
        }

        // The one direct reply goes back to the waiting RPC, everything else to the sender.
        for m in ready.messages {
            if let Some((from, _)) = &reply {
                if m.to == *from && is_response(&m.body) {
                    let (_, tx) = reply.take().unwrap();
                    let _ = tx.send(Some(m));
                    continue;
                }
            }
            let _ = out_tx.send(m);
        }
        if let Some((_, tx)) = reply.take() {
            let _ = tx.send(None);
        }

        for index in ready.committed {
            if let Some((node_id, tx)) = pending_hb.remove(&index) {
                let fsm = replica.fsm();
                let _ = tx.send(Some((fsm.assignment_for(node_id), fsm.catalog_version())));
            }
            if let Some((name, tx)) = pending_decl.remove(&index) {
                // The entry has applied, so the name has an id: find the region it owns. If an
                // identical name was declared first, this resolves to that existing table.
                let fsm = replica.fsm();
                let resolved = fsm.table_id(&name).and_then(|id| {
                    let start = table_prefix(id).to_vec();
                    fsm.assignment()
                        .into_iter()
                        .find(|rs| rs.region.start == start)
                        .map(|rs| (id, rs, fsm.catalog_version()))
                });
                let _ = tx.send(resolved);
            }
            if let Some((count, tx)) = pending_ts.remove(&index) {
                // `None` if allocations parked ahead of this one used up the window.
                let _ = tx.send(replica.hand_out(count).map(|first| (first, count)));
            }
        }

        // Leadership lost: fail every parked proposal.
        if !replica.is_leader() {
            for (_, (_, tx)) in std::mem::take(&mut pending_hb) {
                let _ = tx.send(None);
            }
            for (_, (_, tx)) in std::mem::take(&mut pending_ts).into_iter().chain(std::mem::take(&mut unconfirmed_ts)) {
                let _ = tx.send(None);
            }
            for (_, (_, tx)) in std::mem::take(&mut pending_decl) {
                let _ = tx.send(None);
            }
        }

        let (leader, term) = (replica.leader_id(), replica.current_term());
        if (leader, term) != (last_leader, last_term) {
            if replica.is_leader() {
                eprintln!("[pd raft] node {self_id}: LEADER — won term {term}, now serving PD");
            } else if let Some(l) = leader {
                eprintln!("[pd raft] node {self_id}: FOLLOWER — following node {l} in term {term}");
            } else {
                eprintln!("[pd raft] node {self_id}: no leader yet in term {term}");
            }
            last_leader = leader;
            last_term = term;
        }

        *obs.lock().unwrap() = observe(&replica);
    }
}

/// A leader that is still catching up reports that there is no leader yet, so callers wait and try
/// again.
fn observe(replica: &PdReplica<WalStorage>) -> Observable {
    let is_leader = replica.is_ready_leader();
    let catching_up = replica.is_leader() && !is_leader;
    Observable { is_leader, leader_id: replica.leader_id().filter(|_| !catching_up) }
}
