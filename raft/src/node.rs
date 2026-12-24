//! The Raft state machine (Figure 2 of the Raft paper), with no I/O, clock or threads.
//!
//! The caller drives it with [`RaftNode::tick`], [`RaftNode::step`] and [`RaftNode::propose`].
//! After each call it drains [`RaftNode::take_messages`] and [`RaftNode::take_committed`].
//!
//! Term, vote and log entries are written through [`Storage`] before the reply that depends on them
//! is queued.

use std::collections::{BTreeMap, BTreeSet};

use crate::message::{ConfChange, Entry, EntryType, HardState, Message, MessageBody};
use crate::storage::{Snapshot, Storage};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

/// Static configuration for one Raft peer.
#[derive(Clone, Debug)]
pub struct Config {
    pub id: u64,
    /// All voting members of the group, including `id`.
    pub voters: Vec<u64>,
    /// Base election timeout, in ticks. To avoid split votes, each wait is randomized in
    /// `[election_timeout, 2 * election_timeout)`.
    pub election_timeout: u32,
    /// Heartbeat period, in ticks. Must be less than `election_timeout`, or followers time out
    /// under a live leader.
    pub heartbeat_timeout: u32,
    /// Seed for the randomized election timeout. Explicit so tests are deterministic.
    pub seed: u64,
    /// CheckQuorum: once per election timeout, a leader that heard from less than a majority of
    /// voters since the last check steps down. Otherwise a cut-off leader would keep accepting
    /// writes it can never commit.
    pub check_quorum: bool,
}

impl Config {
    /// Default timeouts (election 10 ticks, heartbeat 1) and a per-id seed, so nodes time out at
    /// different moments.
    pub fn new(id: u64, voters: Vec<u64>) -> Self {
        Self {
            id,
            voters,
            election_timeout: 10,
            heartbeat_timeout: 1,
            seed: id.wrapping_mul(0x9E37_79B9_7F4A_7C15),
            check_quorum: true,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ProposeError {
    /// Only the leader accepts this; redirect to [`RaftNode::leader_id`].
    NotLeader,
    /// A membership change is still uncommitted, and Raft allows one at a time. Retry once it
    /// commits.
    ConfChangeInProgress,
    /// This leader has not committed an entry of its own term yet. Retry shortly.
    NotReady,
    /// A leader may not remove itself. Call [`RaftNode::transfer_leadership`] first, then remove it
    /// from the new leader.
    CannotRemoveLeader,
    /// A leadership transfer is in flight, so proposals are paused while the target catches up.
    /// Retry shortly: it completes or expires within one election timeout.
    TransferInProgress,
    /// The transfer target is this node, a learner or not a member.
    NotAVoter,
}

pub struct RaftNode<S: Storage> {
    id: u64,
    /// The active voters, derived from the base config plus every [`EntryType::ConfChange`] entry
    /// in the log. A change takes effect as soon as its entry is appended (dissertation §4.1), and
    /// truncating the entry reverts it. `recompute_conf` must run after any log mutation.
    voters: Vec<u64>,
    /// Non-voting members, derived with `voters`. They are replicated to, but never counted, asked
    /// for votes or allowed to campaign.
    learners: Vec<u64>,
    /// The log index that set the current membership; 0 for the initial one.
    conf_index: u64,
    /// The initial membership from [`Config`], used as the base while there is no snapshot.
    bootstrap_conf: Vec<u64>,
    storage: S,
    role: Role,

    // Persistent state, mirrored from `storage`. Written through before the node acts on a change.
    current_term: u64,
    voted_for: Option<u64>,

    // Volatile state, all nodes.
    commit_index: u64,
    last_applied: u64,
    leader_id: Option<u64>,

    // Volatile state, candidate.
    votes: BTreeSet<u64>,
    /// Nodes that would vote for this one, from its last pre-vote round.
    pre_votes: BTreeSet<u64>,

    // Volatile state, leader.
    next_index: BTreeMap<u64, u64>,
    match_index: BTreeMap<u64, u64>,

    // Timers (in ticks).
    election_elapsed: u32,
    heartbeat_elapsed: u32,
    randomized_election_timeout: u32,
    election_timeout: u32,
    heartbeat_timeout: u32,
    rng: u64,

    // Leadership transfer in flight (leader only): the target and the ticks it has been pending. It
    // expires after one election timeout so a dead target cannot block proposals.
    transfer_target: Option<u64>,
    transfer_elapsed: u32,

    // CheckQuorum (leader only): voters heard from since the last check, and ticks since then.
    check_quorum: bool,
    recent_active: BTreeSet<u64>,
    quorum_elapsed: u32,

    // ReadIndex (leader only). Each read bumps `read_round`, which every AppendEntries carries.
    // `acked_round[v]` is the highest round `v` has answered this term. A read needs a majority of
    // acks of its round or later.
    read_round: u64,
    acked_round: BTreeMap<u64, u64>,
    /// Ticks since each peer last answered (leader only).
    silence: BTreeMap<u64, u32>,
    /// Ticks since a snapshot was sent to each peer that has not answered it (leader only).
    snapshot_sent: BTreeMap<u64, u32>,
    /// `(ctx, round)`, oldest first. Rounds only grow, so reads confirm in order.
    pending_reads: Vec<(u64, u64)>,
    /// Confirmed `(ctx, read_index)`, drained by `take_read_states`.
    ready_reads: Vec<(u64, u64)>,

    messages: Vec<Message>,

    /// The log holds entries of ours that are sent but not yet durable, so not yet counted.
    unsynced: bool,

    // A snapshot just installed from the leader, drained by `take_snapshot`.
    pending_snapshot: Option<(u64, Vec<u8>)>,
}

impl<S: Storage> RaftNode<S> {
    /// Build a node from its persisted state. It always starts as a `Follower`, but keeps its term,
    /// vote and log, so it never votes twice in a term.
    pub fn new(cfg: Config, storage: S) -> Self {
        let hs = storage.hard_state();
        let bootstrap_conf = cfg.voters.clone();
        // Everything in the snapshot is committed, and the caller loads it before starting.
        let base = storage.first_index() - 1;
        let mut node = Self {
            id: cfg.id,
            voters: cfg.voters,
            learners: Vec::new(),
            conf_index: 0,
            bootstrap_conf,
            storage,
            role: Role::Follower,
            current_term: hs.current_term,
            voted_for: hs.voted_for,
            commit_index: base,
            last_applied: base,
            leader_id: None,
            votes: BTreeSet::new(),
            pre_votes: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            election_elapsed: 0,
            heartbeat_elapsed: 0,
            randomized_election_timeout: cfg.election_timeout,
            election_timeout: cfg.election_timeout.max(1),
            heartbeat_timeout: cfg.heartbeat_timeout.max(1),
            rng: cfg.seed | 1,
            transfer_target: None,
            transfer_elapsed: 0,
            check_quorum: cfg.check_quorum,
            recent_active: BTreeSet::new(),
            quorum_elapsed: 0,
            read_round: 0,
            acked_round: BTreeMap::new(),
            silence: BTreeMap::new(),
            snapshot_sent: BTreeMap::new(),
            pending_reads: Vec::new(),
            ready_reads: Vec::new(),
            messages: Vec::new(),
            unsynced: false,
            pending_snapshot: None,
        };
        node.reset_election_timer();
        // The log or snapshot may hold a newer membership than the bootstrap config.
        node.recompute_conf();
        node
    }

    // ---- inspection ------------------------------------------------------

    pub fn id(&self) -> u64 {
        self.id
    }
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }
    pub fn current_term(&self) -> u64 {
        self.current_term
    }
    pub fn voted_for(&self) -> Option<u64> {
        self.voted_for
    }
    /// Nodes that voted for this candidate, including itself. Meaningful only while
    /// [`Role::Candidate`].
    pub fn votes(&self) -> Vec<u64> {
        self.votes.iter().copied().collect()
    }
    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }
    pub fn last_applied(&self) -> u64 {
        self.last_applied
    }
    pub fn last_log_index(&self) -> u64 {
        self.storage.last_index()
    }
    /// The lowest index the log can still hold: snapshot index + 1, or 1. Drivers use it to decide
    /// when to compact.
    pub fn first_index(&self) -> u64 {
        self.storage.first_index()
    }
    pub fn leader_id(&self) -> Option<u64> {
        self.leader_id
    }
    /// The current voters, derived from the log.
    pub fn voters(&self) -> &[u64] {
        &self.voters
    }
    /// The current learners, derived from the log.
    pub fn learners(&self) -> &[u64] {
        &self.learners
    }
    /// Whether the current membership is committed, so no later leader can undo it.
    pub fn conf_committed(&self) -> bool {
        self.conf_index <= self.commit_index
    }
    /// A peer's `(match_index, last_log_index)` as this leader sees it. When they are equal the
    /// peer holds the whole log, so a learner is ready to promote. `None` if not leader or the peer
    /// is untracked.
    pub fn progress(&self, peer: u64) -> Option<(u64, u64)> {
        if self.role != Role::Leader {
            return None;
        }
        Some((*self.match_index.get(&peer)?, self.storage.last_index()))
    }
    pub fn storage(&self) -> &S {
        &self.storage
    }
    /// The whole live log, for tests.
    pub fn log_entries(&self) -> Vec<Entry> {
        self.storage.entries(1, self.storage.last_index())
    }

    // ---- driver inputs ---------------------------------------------------

    /// Advance the logical clock by one tick.
    pub fn tick(&mut self) {
        self.sync();
        match self.role {
            Role::Leader => {
                // Expire a transfer after one election timeout, so a dead target cannot block
                // proposals.
                if self.transfer_target.is_some() {
                    self.transfer_elapsed += 1;
                    if self.transfer_elapsed >= self.election_timeout {
                        self.transfer_target = None;
                        self.transfer_elapsed = 0;
                    }
                }
                for p in self.replication_peers() {
                    *self.silence.entry(p).or_insert(0) += 1;
                }
                self.snapshot_sent.values_mut().for_each(|ticks| *ticks += 1);
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.heartbeat_timeout {
                    self.heartbeat_elapsed = 0;
                    self.broadcast_append();
                }
                // CheckQuorum: without a majority, another leader may already exist across a
                // partition. Step down rather than take writes that cannot commit.
                self.quorum_elapsed += 1;
                if self.quorum_elapsed >= self.election_timeout {
                    self.quorum_elapsed = 0;
                    let heard = self
                        .voters
                        .iter()
                        .filter(|v| **v == self.id || self.recent_active.contains(v))
                        .count();
                    self.recent_active.clear();
                    if self.check_quorum && heard < self.majority() {
                        let term = self.current_term;
                        self.become_follower(term, None);
                    }
                }
            }
            Role::Follower | Role::Candidate => {
                self.election_elapsed += 1;
                // A non-voter (removed, or still catching up) must never campaign: it would only
                // disrupt the group.
                if self.election_elapsed >= self.randomized_election_timeout && self.is_voter() {
                    self.start_pre_vote();
                }
            }
        }
    }

    /// Append a client command (leader only) and return its log index. It is durable here but not
    /// committed yet.
    pub fn propose(&mut self, data: Vec<u8>) -> Result<u64, ProposeError> {
        let index = self.propose_batch(vec![data])?;
        self.sync();
        Ok(index)
    }

    /// Append commands (leader only) and return the first one's log index. They share one fsync,
    /// which happens in [`sync`](Self::sync): send this node's messages first and the followers
    /// write to disk at the same time as the leader (dissertation §10.2.1).
    pub fn propose_batch(&mut self, commands: Vec<Vec<u8>>) -> Result<u64, ProposeError> {
        if self.role != Role::Leader {
            return Err(ProposeError::NotLeader);
        }
        // The transfer target must catch up with a log that has stopped growing (dissertation
        // §3.10).
        if self.transfer_target.is_some() {
            return Err(ProposeError::TransferInProgress);
        }
        let first = self.storage.last_index() + 1;
        let entries: Vec<Entry> = (first..)
            .zip(commands)
            .map(|(index, data)| Entry::normal(self.current_term, index, data))
            .collect();
        self.storage.append_unsynced(&entries);
        self.unsynced = true;
        self.replicate();
        Ok(first)
    }

    /// Make proposed entries durable, and only then count this leader's own copy towards a majority.
    /// Every `tick` and `step` starts with this, so the node never acts on an entry it could lose.
    pub fn sync(&mut self) {
        if !std::mem::take(&mut self.unsynced) {
            return;
        }
        self.storage.sync();
        let last = self.storage.last_index();
        self.match_index.insert(self.id, last);
        self.next_index.insert(self.id, last + 1);
        // Commits at once in a single-voter group; otherwise waits for acks.
        self.maybe_advance_commit();
    }

    /// Register a linearizable read (leader only) under the caller's `ctx`.
    /// [`take_read_states`](Self::take_read_states) returns it once a majority has acked a
    /// heartbeat sent after this call, which proves this node still led when the read arrived.
    ///
    /// Without that proof, a cut-off leader could return a value the rest have already overwritten.
    pub fn read_index(&mut self, ctx: u64) -> Result<(), ProposeError> {
        if self.role != Role::Leader {
            return Err(ProposeError::NotLeader);
        }
        self.read_round += 1;
        self.pending_reads.push((ctx, self.read_round));
        self.replicate(); // carries the new round without waiting for a tick
        self.advance_reads(); // a single-voter group confirms here
        Ok(())
    }

    /// Take the reads confirmed since the last call, as `(ctx, read_index)`. Answer each only after
    /// applying through `read_index`. Losing leadership drops pending reads, so the caller must
    /// fail any it still holds.
    pub fn take_read_states(&mut self) -> Vec<(u64, u64)> {
        std::mem::take(&mut self.ready_reads)
    }

    /// Confirm pending reads whose round a majority has acked. This waits until the leader has
    /// committed an entry of its own term: before that its `commit_index` may trail the previous
    /// leader's, and a read could miss an acknowledged write.
    fn advance_reads(&mut self) {
        if self.role != Role::Leader
            || self.pending_reads.is_empty()
            || self.storage.term(self.commit_index) != Some(self.current_term)
        {
            return;
        }
        let majority = self.majority();
        let mut confirmed = 0;
        for &(ctx, round) in &self.pending_reads {
            let acks = self
                .voters
                .iter()
                .filter(|v| **v == self.id || self.acked_round.get(v).is_some_and(|r| *r >= round))
                .count();
            if acks < majority {
                break; // rounds only grow, so no later read is confirmed either
            }
            self.ready_reads.push((ctx, self.commit_index));
            confirmed += 1;
        }
        self.pending_reads.drain(..confirmed);
    }

    /// Append a membership change (leader only) and return its log index. It takes effect on append
    /// and commits under the new majority.
    ///
    /// To add a replica safely, use `AddLearner` first (no quorum impact), then `AddNode` to
    /// promote it once it has caught up.
    ///
    /// The leader must first commit an entry of its own term. Otherwise a change an earlier leader
    /// left uncommitted could come back later, and two majorities would not overlap.
    pub fn propose_conf_change(&mut self, cc: ConfChange) -> Result<u64, ProposeError> {
        if self.role != Role::Leader {
            return Err(ProposeError::NotLeader);
        }
        if self.transfer_target.is_some() {
            return Err(ProposeError::TransferInProgress);
        }
        if !self.conf_committed() {
            return Err(ProposeError::ConfChangeInProgress);
        }
        if self.storage.term(self.commit_index) != Some(self.current_term) {
            return Err(ProposeError::NotReady);
        }
        if matches!(cc, ConfChange::RemoveNode(id) if id == self.id) {
            return Err(ProposeError::CannotRemoveLeader);
        }

        // Record the full resulting membership so any replica can adopt it directly.
        let (mut new_voters, mut new_learners) = (self.voters.clone(), self.learners.clone());
        apply_conf_change(&mut new_voters, &mut new_learners, cc);
        new_voters.sort_unstable();
        new_voters.dedup();
        new_learners.sort_unstable();
        new_learners.dedup();

        let index = self.storage.last_index() + 1;
        let entry = Entry {
            term: self.current_term,
            index,
            entry_type: EntryType::ConfChange,
            data: cc.encode(&new_voters, &new_learners),
        };
        self.storage.append(&[entry]);
        self.match_index.insert(self.id, index);
        self.next_index.insert(self.id, index + 1);
        // Effective on append: refresh the members before counting acks.
        self.recompute_conf();
        // Replicate to a new member from index 1; `send_append` sends a snapshot if that is
        // compacted. A promoted learner keeps the progress it already has.
        if let ConfChange::AddNode(id) | ConfChange::AddLearner(id) = cc {
            self.next_index.entry(id).or_insert(1);
            self.match_index.entry(id).or_insert(0);
        }
        self.maybe_advance_commit();
        self.broadcast_append();
        Ok(index)
    }

    /// Start handing leadership to `target` (leader only, dissertation §3.10). Proposals pause
    /// until the target has the whole log, then `TimeoutNow` tells it to campaign at once. The
    /// transfer expires after one election timeout if the target never catches up.
    pub fn transfer_leadership(&mut self, target: u64) -> Result<(), ProposeError> {
        if self.role != Role::Leader {
            return Err(ProposeError::NotLeader);
        }
        if !self.voters.contains(&target) || target == self.id {
            return Err(ProposeError::NotAVoter);
        }
        self.transfer_target = Some(target);
        self.transfer_elapsed = 0;
        if self.progress(target).is_some_and(|(m, last)| m >= last) {
            self.fire_timeout_now(target);
        } else {
            self.send_append(target);
        }
        Ok(())
    }

    /// Tell a caught-up target to campaign, and end the transfer. Its higher term will depose us.
    fn fire_timeout_now(&mut self, target: u64) {
        let term = self.current_term;
        self.send(target, term, MessageBody::TimeoutNow);
        self.transfer_target = None;
        self.transfer_elapsed = 0;
    }

    pub fn step(&mut self, msg: Message) {
        self.sync();
        // A pre-vote names the term it would campaign in. It must not change ours.
        match msg.body {
            MessageBody::RequestVote { last_log_index, last_log_term, pre: true } => {
                return self.handle_pre_vote(msg.from, msg.term, last_log_index, last_log_term);
            }
            MessageBody::RequestVoteResp { granted: true, pre: true } => {
                return self.handle_pre_vote_granted(msg.from, msg.term);
            }
            _ => {}
        }
        // A higher term means we are stale: adopt it and become a follower first (§5.1).
        if msg.term > self.current_term {
            let leader = match msg.body {
                MessageBody::AppendEntries { .. } | MessageBody::InstallSnapshot { .. } => {
                    Some(msg.from)
                }
                _ => None,
            };
            self.become_follower(msg.term, leader);
            // A vote request saves the term together with the vote: each save costs an fsync.
            if !matches!(msg.body, MessageBody::RequestVote { .. }) {
                self.persist_hard_state();
            }
        }

        match msg.body {
            MessageBody::RequestVote {
                last_log_index,
                last_log_term,
                ..
            } => self.handle_request_vote(msg.from, msg.term, last_log_index, last_log_term),
            MessageBody::RequestVoteResp { granted, .. } => {
                self.handle_request_vote_resp(msg.from, msg.term, granted)
            }
            MessageBody::AppendEntries {
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_round,
            } => self.handle_append_entries(
                msg.from,
                msg.term,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_round,
            ),
            MessageBody::AppendEntriesResp {
                success,
                match_index,
                read_round,
            } => self.handle_append_resp(msg.from, msg.term, success, match_index, read_round),
            MessageBody::InstallSnapshot {
                last_included_index,
                last_included_term,
                conf_state,
                learners,
                data,
            } => self.handle_install_snapshot(
                msg.from,
                msg.term,
                last_included_index,
                last_included_term,
                conf_state,
                learners,
                data,
            ),
            MessageBody::InstallSnapshotResp { match_index } => {
                self.handle_install_snapshot_resp(msg.from, msg.term, match_index)
            }
            MessageBody::TimeoutNow => self.handle_timeout_now(msg.term),
        }
    }

    // ---- driver outputs --------------------------------------------------

    pub fn take_messages(&mut self) -> Vec<Message> {
        std::mem::take(&mut self.messages)
    }

    /// Take the entries committed since the last call and advance `last_applied`. The caller must
    /// apply them in order.
    pub fn take_committed(&mut self) -> Vec<Entry> {
        if self.commit_index <= self.last_applied {
            return Vec::new();
        }
        let entries = self.storage.entries(self.last_applied + 1, self.commit_index);
        self.last_applied = self.commit_index;
        entries
    }

    /// Take a snapshot just installed from the leader, as `(last_included_index, data)`. The caller
    /// replaces its state machine with it. Drain this before
    /// [`take_committed`](Self::take_committed), whose entries build on it.
    pub fn take_snapshot(&mut self) -> Option<(u64, Vec<u8>)> {
        self.pending_snapshot.take()
    }

    /// Snapshot state through `index` and discard the log at or below it. `data` is the state the
    /// caller captured at `index`. A no-op if `index` is already compacted or is above
    /// `last_applied`.
    pub fn compact(&mut self, index: u64, data: Vec<u8>) {
        if index <= self.storage.snapshot().map(|s| s.last_included_index).unwrap_or(0)
            || index > self.last_applied
        {
            return;
        }
        let term = self.storage.term(index).expect("compact index must be in the log");
        let (conf_state, learners, _) = self.conf_at(index);
        self.storage.compact(index, term, conf_state, learners, data);
    }

    // ---- role transitions ------------------------------------------------

    /// Whether this node leads, or heard from its leader within the shortest election timeout. Only
    /// meaningful with CheckQuorum: a leader that lost its majority must step down by itself.
    fn has_live_leader(&self) -> bool {
        self.check_quorum
            && (self.role == Role::Leader
                || (self.leader_id.is_some() && self.election_elapsed < self.election_timeout))
    }

    /// Ask whether an election could be won, before starting one (dissertation §9.6).
    ///
    /// Starting an election raises the term, which deposes the current leader even if the election
    /// fails. A node that was removed, cut off or slow would do that again and again, while the
    /// others still hear their leader and answer no here.
    fn start_pre_vote(&mut self) {
        self.role = Role::Follower;
        self.leader_id = None;
        self.reset_election_timer();
        self.pre_votes = BTreeSet::from([self.id]);
        if self.pre_votes.len() >= self.majority() {
            self.start_election();
            return;
        }
        self.request_votes(self.current_term + 1, true);
    }

    fn start_election(&mut self) {
        self.role = Role::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.id);
        self.persist_hard_state();
        self.leader_id = None;
        self.votes.clear();
        self.votes.insert(self.id);
        self.reset_election_timer();

        if self.votes.len() >= self.majority() {
            // A single-voter group elects itself.
            self.become_leader();
            return;
        }

        self.request_votes(self.current_term, false);
    }

    fn request_votes(&mut self, term: u64, pre: bool) {
        let last_log_index = self.storage.last_index();
        let last_log_term = self.last_log_term();
        for p in self.peers() {
            self.send(p, term, MessageBody::RequestVote { last_log_index, last_log_term, pre });
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.leader_id = Some(self.id);
        let last = self.storage.last_index();
        self.next_index.clear();
        self.match_index.clear();
        for p in self.voters.iter().chain(self.learners.iter()).copied().collect::<Vec<_>>() {
            self.next_index.insert(p, last + 1);
            self.match_index.insert(p, 0);
        }
        self.match_index.insert(self.id, last);
        self.heartbeat_elapsed = 0;
        self.transfer_target = None;
        self.transfer_elapsed = 0;
        self.recent_active.clear();
        self.quorum_elapsed = 0;
        self.acked_round.clear();
        self.silence.clear();
        self.snapshot_sent.clear();
        self.pending_reads.clear();
        self.ready_reads.clear();
        // Heartbeat at once so followers reset their election timers.
        self.broadcast_append();
    }

    /// The caller must save a new term before anything is sent or appended.
    fn become_follower(&mut self, term: u64, leader: Option<u64>) {
        if term > self.current_term {
            self.current_term = term;
            self.voted_for = None;
        }
        self.role = Role::Follower;
        self.leader_id = leader;
        self.transfer_target = None;
        self.transfer_elapsed = 0;
        // These reads can no longer be confirmed by this node.
        self.pending_reads.clear();
        self.ready_reads.clear();
        self.reset_election_timer();
    }

    // ---- RPC handlers ----------------------------------------------------

    /// Say whether we would vote for `from` in `term`. Changes nothing here, so nothing is saved.
    fn handle_pre_vote(&mut self, from: u64, term: u64, last_index: u64, last_term: u64) {
        let granted =
            term > self.current_term && !self.has_live_leader() && self.log_covers_ours(last_index, last_term);
        // A refusal carries our term, so a candidate that is behind catches up.
        let term = if granted { term } else { self.current_term };
        self.send(from, term, MessageBody::RequestVoteResp { granted, pre: true });
    }

    fn handle_pre_vote_granted(&mut self, from: u64, term: u64) {
        // A leader found since, or a newer term, ends the round.
        if self.role != Role::Follower || self.leader_id.is_some() || term != self.current_term + 1 {
            return;
        }
        if self.is_voter() && self.voters.contains(&from) {
            self.pre_votes.insert(from);
            if self.pre_votes.len() >= self.majority() {
                self.start_election();
            }
        }
    }

    /// Whether a log ending at `last_index` in `last_term` is at least as up to date as ours. Only
    /// such a node may lead, or committed entries could be lost.
    fn log_covers_ours(&self, last_index: u64, last_term: u64) -> bool {
        (last_term, last_index) >= (self.last_log_term(), self.storage.last_index())
    }

    fn handle_request_vote(
        &mut self,
        from: u64,
        term: u64,
        cand_last_index: u64,
        cand_last_term: u64,
    ) {
        let mut granted = false;
        // Reject a stale term. A higher one was already adopted in `step`, which cleared
        // `voted_for`.
        if term >= self.current_term {
            let log_ok = self.log_covers_ours(cand_last_index, cand_last_term);
            let can_vote = self.voted_for.is_none() || self.voted_for == Some(from);
            if can_vote && log_ok {
                granted = true;
                self.voted_for = Some(from);
                // Give the candidate we voted for time to win.
                self.reset_election_timer();
            }
        }
        self.persist_hard_state();
        let term = self.current_term;
        self.send(from, term, MessageBody::RequestVoteResp { granted, pre: false });
    }

    fn handle_request_vote_resp(&mut self, from: u64, term: u64, granted: bool) {
        if self.role != Role::Candidate || term != self.current_term {
            return; // stale or no longer campaigning
        }
        // Count only voters: a reply from a learner or removed member must not swing an election.
        if granted && self.voters.contains(&from) {
            self.votes.insert(from);
            if self.votes.len() >= self.majority() {
                self.become_leader();
            }
        }
    }

    /// The leader handed leadership to us: campaign now instead of waiting for the timeout.
    fn handle_timeout_now(&mut self, term: u64) {
        // Ignore a stale sender. A non-voter must never campaign.
        if term < self.current_term || !self.is_voter() {
            return;
        }
        self.start_election();
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_append_entries(
        &mut self,
        from: u64,
        term: u64,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<Entry>,
        leader_commit: u64,
        read_round: u64,
    ) {
        if term < self.current_term {
            let t = self.current_term;
            self.send(
                from,
                t,
                MessageBody::AppendEntriesResp {
                    success: false,
                    match_index: 0,
                    read_round,
                },
            );
            return;
        }

        // A valid leader for our term.
        self.role = Role::Follower;
        self.leader_id = Some(from);
        self.reset_election_timer();

        // The snapshot boundary (0 if uncompacted). Everything at or below it is committed, so it
        // must never be truncated or rewritten. An append can still reach below it if it was
        // delayed past an `InstallSnapshot`.
        let base = self.storage.first_index() - 1;
        let last_new_index = prev_log_index + entries.len() as u64;

        // Fully covered by the snapshot: report our real match point.
        if last_new_index <= base {
            let t = self.current_term;
            self.send(
                from,
                t,
                MessageBody::AppendEntriesResp { success: true, match_index: base, read_round },
            );
            return;
        }

        // Log Matching: our entry at `prev_log_index` must have `prev_log_term`. Below `base` that
        // entry is in the snapshot and committed, so it matches.
        if prev_log_index >= base && self.storage.term(prev_log_index) != Some(prev_log_term) {
            let t = self.current_term;
            self.send(
                from,
                t,
                MessageBody::AppendEntriesResp {
                    success: false,
                    match_index: 0,
                    read_round,
                },
            );
            return;
        }

        // Append the new entries, truncating at the first conflict above the snapshot.
        let mut append_from = None;
        let mut truncated = false;
        for (k, e) in entries.iter().enumerate() {
            let idx = prev_log_index + 1 + k as u64;
            if idx <= base {
                continue; // in the snapshot
            }
            if idx <= self.storage.last_index() {
                if self.storage.term(idx) != Some(e.term) {
                    self.storage.truncate_suffix(idx);
                    truncated = true;
                    append_from = Some(k);
                    break;
                }
                // already present
            } else {
                append_from = Some(k);
                break;
            }
        }
        if let Some(k) = append_from {
            let new = &entries[k..];
            self.storage.append(new);
            // Recomputing reads the whole log, so do it only if the membership may have changed.
            if truncated || new.iter().any(|e| e.entry_type == EntryType::ConfChange) {
                self.recompute_conf();
            }
        }

        if leader_commit > self.commit_index {
            self.commit_index = leader_commit.min(last_new_index);
        }

        let t = self.current_term;
        self.send(
            from,
            t,
            MessageBody::AppendEntriesResp {
                success: true,
                match_index: last_new_index,
                read_round,
            },
        );
    }

    fn handle_append_resp(
        &mut self,
        from: u64,
        term: u64,
        success: bool,
        match_index: u64,
        read_round: u64,
    ) {
        if self.role != Role::Leader || term != self.current_term {
            return; // stale response
        }
        // Any answer in this term, even a log mismatch, shows `from` still accepts this leader. It
        // counts for CheckQuorum and acks the round it echoes.
        self.recent_active.insert(from);
        let returned = self.is_silent(from);
        self.silence.insert(from, 0);
        let acked = self.acked_round.entry(from).or_insert(0);
        *acked = (*acked).max(read_round);
        if success {
            let prev = *self.match_index.get(&from).unwrap_or(&0);
            // A reordered response must not move a peer's match point back.
            let m = match_index.max(prev);
            self.match_index.insert(from, m);
            self.next_index.insert(from, m + 1);
            self.maybe_advance_commit();
            if self.transfer_target == Some(from) && m >= self.storage.last_index() {
                self.fire_timeout_now(from);
            }
            if m + 1 >= self.storage.first_index() {
                self.snapshot_sent.remove(&from); // installed, even if its answer was lost
            }
            // A silent peer was sent no entries, so send what it missed.
            if returned && m < self.storage.last_index() {
                self.send_append(from);
            }
        } else if !self.snapshot_sent.contains_key(&from) {
            // Log mismatch: step `next_index` back by one and retry at once.
            let next = self.next_index.get(&from).copied().unwrap_or(1);
            self.next_index.insert(from, next.saturating_sub(1).max(1));
            self.send_append(from);
        }
        // Runs last: this response may have committed the term's first entry, which reads wait for.
        self.advance_reads();
    }

    /// Install a snapshot sent because the leader compacted entries we still need. The caller
    /// collects the data with [`take_snapshot`](Self::take_snapshot).
    #[allow(clippy::too_many_arguments)]
    fn handle_install_snapshot(
        &mut self,
        from: u64,
        term: u64,
        last_included_index: u64,
        last_included_term: u64,
        conf_state: Vec<u64>,
        learners: Vec<u64>,
        data: Vec<u8>,
    ) {
        if term < self.current_term {
            let t = self.current_term;
            self.send(from, t, MessageBody::InstallSnapshotResp { match_index: 0 });
            return;
        }
        // A valid leader for our term.
        self.role = Role::Follower;
        self.leader_id = Some(from);
        self.reset_election_timer();

        // Already at or past this snapshot: just report our match point.
        if last_included_index <= self.commit_index {
            let t = self.current_term;
            let m = self.commit_index;
            self.send(from, t, MessageBody::InstallSnapshotResp { match_index: m });
            return;
        }

        // The snapshot replaces our log and state through its index.
        self.storage.apply_snapshot(Snapshot {
            last_included_index,
            last_included_term,
            conf_state,
            learners,
            data: data.clone(),
        });
        self.commit_index = last_included_index;
        self.last_applied = last_included_index;
        self.pending_snapshot = Some((last_included_index, data));
        // Adopt the membership the snapshot carried.
        self.recompute_conf();

        let t = self.current_term;
        self.send(
            from,
            t,
            MessageBody::InstallSnapshotResp { match_index: last_included_index },
        );
    }

    fn handle_install_snapshot_resp(&mut self, from: u64, term: u64, match_index: u64) {
        if self.role != Role::Leader || term != self.current_term {
            return; // stale response
        }
        self.recent_active.insert(from);
        self.silence.insert(from, 0);
        self.snapshot_sent.remove(&from);
        let prev = *self.match_index.get(&from).unwrap_or(&0);
        let m = match_index.max(prev);
        self.match_index.insert(from, m);
        self.next_index.insert(from, m + 1);
        self.maybe_advance_commit();
    }

    // ---- commit / replication helpers ------------------------------------

    /// Advance `commit_index` to the highest N that a majority of voters hold and whose term is the
    /// current one. Entries from earlier terms commit only indirectly, through a later entry of
    /// this term (Figure 8 of the paper).
    fn maybe_advance_commit(&mut self) {
        let majority = self.majority();
        let mut n = self.storage.last_index();
        while n > self.commit_index {
            if self.storage.term(n) == Some(self.current_term) {
                let count = self
                    .voters
                    .iter()
                    .filter(|v| *self.match_index.get(v).unwrap_or(&0) >= n)
                    .count();
                if count >= majority {
                    self.commit_index = n;
                    // This may be the term's first commit, which reads wait for. In a single-voter
                    // group no response will arrive to trigger it.
                    self.advance_reads();
                    return;
                }
            }
            n -= 1;
        }
    }

    /// Heartbeat every peer, with the entries each one needs. A silent peer gets none: it is
    /// probably down, and the whole backlog would be rebuilt and resent on every tick.
    fn broadcast_append(&mut self) {
        for p in self.replication_peers() {
            if self.is_silent(p) {
                self.send_entries(p, false);
            } else {
                self.send_append(p);
            }
        }
    }

    /// Send new entries or a new read round now. A silent peer waits for the next heartbeat.
    fn replicate(&mut self) {
        for p in self.replication_peers() {
            if !self.is_silent(p) {
                self.send_append(p);
            }
        }
    }

    /// Whether `peer` has missed several heartbeats in a row (leader only).
    pub fn is_silent(&self, peer: u64) -> bool {
        self.silence.get(&peer).is_some_and(|ticks| *ticks > 3 * self.heartbeat_timeout)
    }

    fn send_append(&mut self, to: u64) {
        let last = self.storage.last_index();
        let next = self.next_index.get(&to).copied().unwrap_or(last + 1);
        if next >= self.storage.first_index() {
            self.send_entries(to, true);
            return;
        }
        // The follower needs entries already compacted away: send a snapshot. It is large, so give
        // the follower time to answer before sending it again; until then just heartbeat.
        if self.snapshot_sent.get(&to).is_some_and(|ticks| *ticks < 3 * self.election_timeout) {
            self.send_entries(to, false);
        } else {
            self.snapshot_sent.insert(to, 0);
            self.send_snapshot(to);
        }
    }

    /// Send an `AppendEntries`. Without entries it only asserts leadership and carries the commit
    /// index and read round; the answer still shows whether the logs match.
    fn send_entries(&mut self, to: u64, with_entries: bool) {
        let last = self.storage.last_index();
        let next = self.next_index.get(&to).copied().unwrap_or(last + 1);
        let prev_log_index = next.saturating_sub(1);
        let prev_log_term = self.storage.term(prev_log_index).unwrap_or(0);
        let entries = if with_entries { self.storage.entries(next, last) } else { Vec::new() };
        let term = self.current_term;
        let leader_commit = self.commit_index;
        let read_round = self.read_round;
        self.send(
            to,
            term,
            MessageBody::AppendEntries {
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_round,
            },
        );
    }

    fn send_snapshot(&mut self, to: u64) {
        let Some(snap) = self.storage.snapshot() else {
            return;
        };
        let term = self.current_term;
        self.send(
            to,
            term,
            MessageBody::InstallSnapshot {
                last_included_index: snap.last_included_index,
                last_included_term: snap.last_included_term,
                conf_state: snap.conf_state,
                learners: snap.learners,
                data: snap.data,
            },
        );
    }

    // ---- small utilities -------------------------------------------------

    fn send(&mut self, to: u64, term: u64, body: MessageBody) {
        self.messages.push(Message {
            from: self.id,
            to,
            term,
            body,
        });
    }

    /// Save the term and vote, if they changed.
    fn persist_hard_state(&mut self) {
        let state = HardState { current_term: self.current_term, voted_for: self.voted_for };
        if state != self.storage.hard_state() {
            self.storage.save_hard_state(state);
        }
    }

    fn majority(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    /// The other voters. Vote requests go only here, never to learners.
    fn peers(&self) -> Vec<u64> {
        self.voters.iter().copied().filter(|p| *p != self.id).collect()
    }

    /// Everyone the leader replicates to: the other voters and the learners.
    fn replication_peers(&self) -> Vec<u64> {
        self.voters
            .iter()
            .chain(self.learners.iter())
            .copied()
            .filter(|p| *p != self.id)
            .collect()
    }

    fn is_voter(&self) -> bool {
        self.voters.contains(&self.id)
    }

    // ---- membership (single-server config changes) -------

    /// The `(voters, learners)` as of `index`, and the log index that set them: the base config
    /// (snapshot, else bootstrap), overridden by the last membership change at or below `index`.
    fn conf_at(&self, index: u64) -> (Vec<u64>, Vec<u64>, u64) {
        let (mut voters, mut learners, mut set_at) = match self.storage.snapshot() {
            Some(s) => (s.conf_state, s.learners, s.last_included_index),
            None => (self.bootstrap_conf.clone(), Vec::new(), 0),
        };
        // Each entry records the full resulting membership, so the last one wins.
        for e in self.storage.entries(self.storage.first_index(), index) {
            if e.entry_type == EntryType::ConfChange {
                if let Some((_, v, l)) = ConfChange::decode(&e.data) {
                    (voters, learners, set_at) = (v, l, e.index);
                }
            }
        }
        voters.sort_unstable();
        voters.dedup();
        learners.sort_unstable();
        learners.dedup();
        (voters, learners, set_at)
    }

    /// Re-derive the members after any log mutation. A leader that is no longer a voter steps down,
    /// and a transfer to a node that is no longer a voter is dropped.
    fn recompute_conf(&mut self) {
        (self.voters, self.learners, self.conf_index) = self.conf_at(self.storage.last_index());
        if let Some(t) = self.transfer_target {
            if !self.voters.contains(&t) {
                self.transfer_target = None;
                self.transfer_elapsed = 0;
            }
        }
        if self.role == Role::Leader && !self.is_voter() {
            self.become_follower(self.current_term, None);
        }
    }

    fn last_log_term(&self) -> u64 {
        self.storage.term(self.storage.last_index()).unwrap_or(0)
    }

    fn next_rand(&mut self) -> u64 {
        // xorshift64
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng = x;
        x
    }

    fn reset_election_timer(&mut self) {
        self.election_elapsed = 0;
        let span = self.election_timeout;
        self.randomized_election_timeout = span + (self.next_rand() % span as u64) as u32;
    }
}

/// Apply one change to the member sets. `AddNode` moves a learner across to the voters.
/// `AddLearner` on a voter is a no-op, so it never demotes one.
fn apply_conf_change(voters: &mut Vec<u64>, learners: &mut Vec<u64>, cc: ConfChange) {
    match cc {
        ConfChange::AddNode(id) => {
            learners.retain(|l| *l != id);
            if !voters.contains(&id) {
                voters.push(id);
            }
        }
        ConfChange::RemoveNode(id) => {
            voters.retain(|v| *v != id);
            learners.retain(|l| *l != id);
        }
        ConfChange::AddLearner(id) => {
            if !voters.contains(&id) && !learners.contains(&id) {
                learners.push(id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MemStorage;

    fn node(id: u64, voters: &[u64]) -> RaftNode<MemStorage> {
        RaftNode::new(Config::new(id, voters.to_vec()), MemStorage::new())
    }

    /// Node 1 of three, campaigning after node 2 said it would vote for it.
    fn candidate() -> RaftNode<MemStorage> {
        let mut n = node(1, &[1, 2, 3]);
        while n.take_messages().is_empty() {
            n.tick();
        }
        assert_eq!((n.role(), n.current_term()), (Role::Follower, 0), "only asking so far");
        let body = MessageBody::RequestVoteResp { granted: true, pre: true };
        n.step(Message { from: 2, to: 1, term: 1, body });
        n
    }

    #[test]
    fn single_node_self_elects_on_timeout() {
        let mut n = node(1, &[1]);
        for _ in 0..40 {
            n.tick();
            if n.is_leader() {
                break;
            }
        }
        assert!(n.is_leader());
        assert_eq!(n.current_term(), 1);
    }

    #[test]
    fn a_batch_is_sent_before_it_is_durable_but_counted_only_after() {
        let mut n = node(1, &[1]);
        while !n.is_leader() {
            n.tick();
        }
        // Alone, the leader's own copy is the majority, so counting it early would commit at once.
        assert_eq!(n.propose_batch(vec![b"a".to_vec(), b"b".to_vec()]), Ok(1));
        assert!(n.take_committed().is_empty(), "not durable, so not committed");
        n.sync();
        assert_eq!(n.take_committed().len(), 2);

        let mut n = candidate();
        let (term, body) = (n.current_term(), MessageBody::RequestVoteResp { granted: true, pre: false });
        n.step(Message { from: 2, to: 1, term, body });
        n.take_messages();
        n.propose_batch(vec![b"a".to_vec(), b"b".to_vec()]).unwrap();
        let sent = n.take_messages();
        assert_eq!(sent.len(), 2, "one message per follower, before the fsync");
        assert!(sent.iter().all(
            |m| matches!(&m.body, MessageBody::AppendEntries { entries, .. } if entries.len() == 2)
        ));
    }

    #[test]
    fn candidate_votes_for_itself_and_persists_term() {
        let n = candidate();
        assert_eq!(n.role(), Role::Candidate);
        assert_eq!(n.voted_for(), Some(1));
        assert_eq!(n.storage().hard_state().current_term, n.current_term());
        assert_eq!(n.storage().hard_state().voted_for, Some(1));
    }

    #[test]
    fn rejects_vote_for_shorter_log() {
        let mut leader = candidate();
        let term = leader.current_term();
        let _ = leader.take_messages();
        leader.step(Message {
            from: 2,
            to: 1,
            term,
            body: MessageBody::RequestVoteResp { granted: true, pre: false },
        });
        assert!(leader.is_leader());
        let _ = leader.take_messages();
        leader.propose(b"a".to_vec()).unwrap();
        leader.propose(b"b".to_vec()).unwrap();
        let _ = leader.take_messages();

        leader.step(Message {
            from: 2,
            to: 1,
            term: leader.current_term() + 5,
            body: MessageBody::RequestVote {
                last_log_index: 0,
                last_log_term: 0,
                pre: false,
            },
        });
        let out = leader.take_messages();
        let granted = matches!(
            out.last().map(|m| &m.body),
            Some(MessageBody::RequestVoteResp { granted: true, .. })
        );
        assert!(!granted, "must not vote for a candidate with a shorter log");
        // It still adopts the higher term.
        assert_eq!(leader.role(), Role::Follower);
    }

    fn ent(term: u64, index: u64) -> Entry {
        Entry::normal(term, index, vec![index as u8])
    }

    #[test]
    fn stale_append_below_snapshot_is_ignored() {
        // A reordering transport can deliver an append for entries already snapshotted. It must not
        // panic or rewrite them.
        let mut n = node(2, &[1, 2, 3]);
        // Install a snapshot through index 64.
        n.step(Message {
            from: 1,
            to: 2,
            term: 1,
            body: MessageBody::InstallSnapshot {
                last_included_index: 64,
                last_included_term: 1,
                conf_state: vec![1, 2, 3],
                learners: vec![],
                data: b"snap".to_vec(),
            },
        });
        assert_eq!(n.first_index(), 65);
        assert_eq!(n.last_log_index(), 64);
        assert_eq!(n.commit_index(), 64);
        let _ = n.take_snapshot();
        let _ = n.take_messages();

        // A late append, fully covered by the snapshot, must not touch the log.
        n.step(Message {
            from: 1,
            to: 2,
            term: 1,
            body: MessageBody::AppendEntries {
                prev_log_index: 0,
                prev_log_term: 0,
                entries: (1..=5).map(|i| ent(1, i)).collect(),
                leader_commit: 64,
                read_round: 0,
            },
        });
        assert_eq!(n.first_index(), 65, "snapshot boundary preserved");
        assert_eq!(n.last_log_index(), 64, "no entries below the snapshot were spliced in");
        // It acks its real match point, the snapshot index.
        let ack = n.take_messages();
        assert!(matches!(
            ack.last().map(|m| &m.body),
            Some(MessageBody::AppendEntriesResp { success: true, match_index: 64, .. })
        ));

        // An append that crosses the boundary adds only the entries above it (65..=70).
        n.step(Message {
            from: 1,
            to: 2,
            term: 1,
            body: MessageBody::AppendEntries {
                prev_log_index: 0,
                prev_log_term: 0,
                entries: (1..=70).map(|i| ent(1, i)).collect(),
                leader_commit: 70,
                read_round: 0,
            },
        });
        assert_eq!(n.last_log_index(), 70, "the above-snapshot tail was appended");
        assert_eq!(n.first_index(), 65, "snapshot boundary still intact");
        assert_eq!(n.storage().term(65), Some(1));
    }

    /// A single-node group's leader, enough to test the leader-only membership checks.
    fn solo_leader(id: u64) -> RaftNode<MemStorage> {
        let mut n = node(id, &[id]);
        for _ in 0..40 {
            n.tick();
            if n.is_leader() {
                break;
            }
        }
        assert!(n.is_leader());
        n.propose(Vec::new()).unwrap(); // a leader's no-op, committed at once
        n
    }

    /// A new leader may hold a membership change its predecessor never committed. It must settle
    /// the log before starting another.
    #[test]
    fn a_new_leader_commits_before_it_changes_the_membership() {
        let mut n = node(1, &[1]);
        while !n.is_leader() {
            n.tick();
        }
        assert_eq!(n.propose_conf_change(ConfChange::AddLearner(2)), Err(ProposeError::NotReady));
        n.propose(Vec::new()).unwrap();
        assert!(n.propose_conf_change(ConfChange::AddLearner(2)).is_ok());
    }

    #[test]
    fn conf_change_is_effective_on_append_and_gated_one_at_a_time() {
        let mut n = solo_leader(1);
        assert_eq!(n.voters(), &[1]);

        // Effective on append, before commit.
        let idx = n.propose_conf_change(ConfChange::AddNode(2)).unwrap();
        assert_eq!(n.voters(), &[1, 2]);
        assert!(idx >= 1);

        // Node 2 never acks here, so the first change stays pending.
        assert_eq!(
            n.propose_conf_change(ConfChange::AddNode(3)),
            Err(ProposeError::ConfChangeInProgress)
        );
    }

    #[test]
    fn leader_refuses_to_remove_itself() {
        let mut n = solo_leader(1);
        assert_eq!(
            n.propose_conf_change(ConfChange::RemoveNode(1)),
            Err(ProposeError::CannotRemoveLeader)
        );
    }

    #[test]
    fn non_leader_conf_change_is_rejected() {
        let mut n = node(2, &[1, 2, 3]);
        assert_eq!(
            n.propose_conf_change(ConfChange::AddNode(4)),
            Err(ProposeError::NotLeader)
        );
    }

    #[test]
    fn config_recovers_from_the_log_on_restart() {
        let storage = {
            let mut n = solo_leader(1);
            n.propose_conf_change(ConfChange::AddNode(2)).unwrap();
            assert_eq!(n.voters(), &[1, 2]);
            n.storage().clone()
        };
        // Restart with the bootstrap config [1]; the log's change must override it.
        let restarted = RaftNode::new(Config::new(1, vec![1]), storage);
        assert_eq!(restarted.voters(), &[1, 2], "membership recovered from the log");
    }
}
