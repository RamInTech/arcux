//! The Raft state machine. The caller drives it with [`RaftNode::tick`], [`RaftNode::step`] and
//! [`RaftNode::propose`], then drains [`RaftNode::take_messages`] and [`RaftNode::take_committed`].

use std::collections::{BTreeMap, BTreeSet};

use crate::message::{ConfChange, Entry, EntryType, HardState, Message, MessageBody};
use crate::storage::{Snapshot, Storage};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub id: u64,
    pub voters: Vec<u64>,
    /// In ticks. Each wait is randomized in `[election_timeout, 2 * election_timeout)`.
    pub election_timeout: u32,
    /// In ticks. Must be less than `election_timeout`.
    pub heartbeat_timeout: u32,
    pub seed: u64,
    /// A leader that loses contact with a majority steps down, instead of accepting writes it can
    /// never commit.
    pub check_quorum: bool,
}

impl Config {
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
    NotLeader,
    /// Raft allows one uncommitted membership change at a time. Retry.
    ConfChangeInProgress,
    /// This leader has not committed an entry of its own term yet. Retry.
    NotReady,
    /// Transfer leadership first, then remove it from the new leader.
    CannotRemoveLeader,
    /// Proposals are paused until the transfer completes or expires. Retry.
    TransferInProgress,
    NotAVoter,
}

pub struct RaftNode<S: Storage> {
    id: u64,
    /// Derived from the log, so `recompute_conf` must run after any log change. A membership change
    /// takes effect when appended, and truncating its entry reverts it.
    voters: Vec<u64>,
    learners: Vec<u64>,
    /// The log index that set the current membership; 0 for the initial one.
    conf_index: u64,
    bootstrap_conf: Vec<u64>,
    storage: S,
    role: Role,

    // Persistent; saved before the node acts on a change.
    current_term: u64,
    voted_for: Option<u64>,

    commit_index: u64,
    last_applied: u64,
    leader_id: Option<u64>,

    votes: BTreeSet<u64>,
    pre_votes: BTreeSet<u64>,

    next_index: BTreeMap<u64, u64>,
    match_index: BTreeMap<u64, u64>,

    election_elapsed: u32,
    heartbeat_elapsed: u32,
    randomized_election_timeout: u32,
    election_timeout: u32,
    heartbeat_timeout: u32,
    rng: u64,

    // The target and the ticks it has been pending.
    transfer_target: Option<u64>,
    transfer_elapsed: u32,

    check_quorum: bool,
    recent_active: BTreeSet<u64>,
    quorum_elapsed: u32,

    // `acked_round[v]` is the highest round `v` has answered this term. A read needs a majority of
    // acks of its round or later.
    read_round: u64,
    acked_round: BTreeMap<u64, u64>,
    /// Ticks since each peer last answered.
    silence: BTreeMap<u64, u32>,
    /// Ticks since a snapshot was sent to each peer that has not answered it.
    snapshot_sent: BTreeMap<u64, u32>,
    /// `(ctx, round)`, oldest first.
    pending_reads: Vec<(u64, u64)>,
    /// `(ctx, read_index)`.
    ready_reads: Vec<(u64, u64)>,

    messages: Vec<Message>,

    /// The log holds entries that are not yet durable, so not yet counted.
    unsynced: bool,

    pending_snapshot: Option<(u64, Vec<u8>)>,
}

impl<S: Storage> RaftNode<S> {
    pub fn new(cfg: Config, storage: S) -> Self {
        let hs = storage.hard_state();
        let bootstrap_conf = cfg.voters.clone();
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
        node.recompute_conf();
        node
    }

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
    pub fn first_index(&self) -> u64 {
        self.storage.first_index()
    }
    pub fn leader_id(&self) -> Option<u64> {
        self.leader_id
    }
    pub fn voters(&self) -> &[u64] {
        &self.voters
    }
    pub fn learners(&self) -> &[u64] {
        &self.learners
    }
    /// Once committed, no later leader can undo it.
    pub fn conf_committed(&self) -> bool {
        self.conf_index <= self.commit_index
    }
    /// A peer's `(match_index, last_log_index)`. When equal, a learner is ready to promote.
    pub fn progress(&self, peer: u64) -> Option<(u64, u64)> {
        if self.role != Role::Leader {
            return None;
        }
        Some((*self.match_index.get(&peer)?, self.storage.last_index()))
    }
    pub fn storage(&self) -> &S {
        &self.storage
    }
    pub fn log_entries(&self) -> Vec<Entry> {
        self.storage.entries(1, self.storage.last_index())
    }

    pub fn tick(&mut self) {
        self.sync();
        match self.role {
            Role::Leader => {
                // Expire the transfer, so a dead target cannot block proposals.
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
                // A removed or catching-up node would only disrupt the group.
                if self.election_elapsed >= self.randomized_election_timeout && self.is_voter() {
                    self.start_pre_vote();
                }
            }
        }
    }

    /// The entry is durable here but not committed yet.
    pub fn propose(&mut self, data: Vec<u8>) -> Result<u64, ProposeError> {
        let index = self.propose_batch(vec![data])?;
        self.sync();
        Ok(index)
    }

    /// Returns the first command's log index. Send this node's messages before calling
    /// [`sync`](Self::sync), so followers write to disk at the same time as the leader.
    pub fn propose_batch(&mut self, commands: Vec<Vec<u8>>) -> Result<u64, ProposeError> {
        if self.role != Role::Leader {
            return Err(ProposeError::NotLeader);
        }
        // The target must catch up with a log that has stopped growing.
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

    /// The leader's own copy counts towards a majority only once it is durable.
    pub fn sync(&mut self) {
        if !std::mem::take(&mut self.unsynced) {
            return;
        }
        self.storage.sync();
        let last = self.storage.last_index();
        self.match_index.insert(self.id, last);
        self.next_index.insert(self.id, last + 1);
        self.maybe_advance_commit();
    }

    /// Register a linearizable read. [`take_read_states`](Self::take_read_states) returns it once a
    /// majority has acked a heartbeat sent after this call, which proves this node still led.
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

    /// Reads confirmed since the last call, as `(ctx, read_index)`. Answer each only after applying
    /// through `read_index`. Losing leadership drops pending reads.
    pub fn take_read_states(&mut self) -> Vec<(u64, u64)> {
        std::mem::take(&mut self.ready_reads)
    }

    /// Waits for a commit in the leader's own term: before that, `commit_index` may trail the
    /// previous leader's and a read could miss an acknowledged write.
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

    /// Takes effect on append. To add a replica safely, use `AddLearner`, then `AddNode` once it
    /// has caught up.
    ///
    /// The leader must first commit an entry of its own term. Otherwise a change an earlier leader
    /// left uncommitted could come back, and two majorities would not overlap.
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
        self.recompute_conf();
        // A promoted learner keeps the progress it already has.
        if let ConfChange::AddNode(id) | ConfChange::AddLearner(id) = cc {
            self.next_index.entry(id).or_insert(1);
            self.match_index.entry(id).or_insert(0);
        }
        self.maybe_advance_commit();
        self.broadcast_append();
        Ok(index)
    }

    /// Proposals pause until the target has the whole log and is told to campaign.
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

    fn fire_timeout_now(&mut self, target: u64) {
        let term = self.current_term;
        self.send(target, term, MessageBody::TimeoutNow);
        self.transfer_target = None;
        self.transfer_elapsed = 0;
    }

    pub fn step(&mut self, msg: Message) {
        self.sync();
        // A pre-vote must not change our term.
        match msg.body {
            MessageBody::RequestVote { last_log_index, last_log_term, pre: true } => {
                return self.handle_pre_vote(msg.from, msg.term, last_log_index, last_log_term);
            }
            MessageBody::RequestVoteResp { granted: true, pre: true } => {
                return self.handle_pre_vote_granted(msg.from, msg.term);
            }
            _ => {}
        }
        if msg.term > self.current_term {
            let leader = match msg.body {
                MessageBody::AppendEntries { .. } | MessageBody::InstallSnapshot { .. } => {
                    Some(msg.from)
                }
                _ => None,
            };
            self.become_follower(msg.term, leader);
            // A vote request saves the term together with the vote, to save an fsync.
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

    pub fn take_messages(&mut self) -> Vec<Message> {
        std::mem::take(&mut self.messages)
    }

    /// The caller must apply these in order.
    pub fn take_committed(&mut self) -> Vec<Entry> {
        if self.commit_index <= self.last_applied {
            return Vec::new();
        }
        let entries = self.storage.entries(self.last_applied + 1, self.commit_index);
        self.last_applied = self.commit_index;
        entries
    }

    /// A snapshot installed from the leader. Drain it before
    /// [`take_committed`](Self::take_committed), whose entries build on it.
    pub fn take_snapshot(&mut self) -> Option<(u64, Vec<u8>)> {
        self.pending_snapshot.take()
    }

    /// `data` is the state the caller captured at `index`.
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

    /// Only meaningful with CheckQuorum: a leader that lost its majority must step down by itself.
    fn has_live_leader(&self) -> bool {
        self.check_quorum
            && (self.role == Role::Leader
                || (self.leader_id.is_some() && self.election_elapsed < self.election_timeout))
    }

    /// Ask whether an election could be won, before starting one (dissertation §9.6). Starting one
    /// raises the term, which deposes a healthy leader even if the election fails.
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
        self.pending_reads.clear();
        self.ready_reads.clear();
        self.reset_election_timer();
    }

    fn handle_pre_vote(&mut self, from: u64, term: u64, last_index: u64, last_term: u64) {
        let granted =
            term > self.current_term && !self.has_live_leader() && self.log_covers_ours(last_index, last_term);
        // A refusal carries our term, so a candidate that is behind catches up.
        let term = if granted { term } else { self.current_term };
        self.send(from, term, MessageBody::RequestVoteResp { granted, pre: true });
    }

    fn handle_pre_vote_granted(&mut self, from: u64, term: u64) {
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

    /// Only a node whose log is at least as up to date may lead, or committed entries could be
    /// lost.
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
        if term >= self.current_term {
            let log_ok = self.log_covers_ours(cand_last_index, cand_last_term);
            let can_vote = self.voted_for.is_none() || self.voted_for == Some(from);
            if can_vote && log_ok {
                granted = true;
                self.voted_for = Some(from);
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
        // A reply from a learner or removed member must not swing an election.
        if granted && self.voters.contains(&from) {
            self.votes.insert(from);
            if self.votes.len() >= self.majority() {
                self.become_leader();
            }
        }
    }

    fn handle_timeout_now(&mut self, term: u64) {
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

        self.role = Role::Follower;
        self.leader_id = Some(from);
        self.reset_election_timer();

        // Everything up to the snapshot is committed and must never be rewritten, but a delayed
        // append can still reach below it.
        let base = self.storage.first_index() - 1;
        let last_new_index = prev_log_index + entries.len() as u64;

        if last_new_index <= base {
            let t = self.current_term;
            self.send(
                from,
                t,
                MessageBody::AppendEntriesResp { success: true, match_index: base, read_round },
            );
            return;
        }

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
        // Even a log mismatch shows that `from` still accepts this leader.
        self.recent_active.insert(from);
        let returned = self.is_silent(from);
        self.silence.insert(from, 0);
        let acked = self.acked_round.entry(from).or_insert(0);
        *acked = (*acked).max(read_round);
        if success {
            let prev = *self.match_index.get(&from).unwrap_or(&0);
            // A reordered response must not move the match point back.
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
            if returned && m < self.storage.last_index() {
                self.send_append(from);
            }
        } else if !self.snapshot_sent.contains_key(&from) {
            let next = self.next_index.get(&from).copied().unwrap_or(1);
            self.next_index.insert(from, next.saturating_sub(1).max(1));
            self.send_append(from);
        }
        // Runs last: this response may have committed the term's first entry, which reads wait for.
        self.advance_reads();
    }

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
        self.role = Role::Follower;
        self.leader_id = Some(from);
        self.reset_election_timer();

        if last_included_index <= self.commit_index {
            let t = self.current_term;
            let m = self.commit_index;
            self.send(from, t, MessageBody::InstallSnapshotResp { match_index: m });
            return;
        }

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

    /// Only an entry of the current term commits directly; earlier ones commit through it (Figure
    /// 8).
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
                    // This may be the term's first commit, which reads wait for.
                    self.advance_reads();
                    return;
                }
            }
            n -= 1;
        }
    }

    /// A silent peer gets no entries: it is probably down, and its backlog would be resent on every
    /// tick.
    fn broadcast_append(&mut self) {
        for p in self.replication_peers() {
            if self.is_silent(p) {
                self.send_entries(p, false);
            } else {
                self.send_append(p);
            }
        }
    }

    fn replicate(&mut self) {
        for p in self.replication_peers() {
            if !self.is_silent(p) {
                self.send_append(p);
            }
        }
    }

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
        // A snapshot is large, so give the follower time to answer before sending it again.
        if self.snapshot_sent.get(&to).is_some_and(|ticks| *ticks < 3 * self.election_timeout) {
            self.send_entries(to, false);
        } else {
            self.snapshot_sent.insert(to, 0);
            self.send_snapshot(to);
        }
    }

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

    fn send(&mut self, to: u64, term: u64, body: MessageBody) {
        self.messages.push(Message {
            from: self.id,
            to,
            term,
            body,
        });
    }

    fn persist_hard_state(&mut self) {
        let state = HardState { current_term: self.current_term, voted_for: self.voted_for };
        if state != self.storage.hard_state() {
            self.storage.save_hard_state(state);
        }
    }

    fn majority(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    /// Vote requests go only here, never to learners.
    fn peers(&self) -> Vec<u64> {
        self.voters.iter().copied().filter(|p| *p != self.id).collect()
    }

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

    /// The `(voters, learners)` as of `index`, and the log index that set them.
    fn conf_at(&self, index: u64) -> (Vec<u64>, Vec<u64>, u64) {
        let (mut voters, mut learners, mut set_at) = match self.storage.snapshot() {
            Some(s) => (s.conf_state, s.learners, s.last_included_index),
            None => (self.bootstrap_conf.clone(), Vec::new(), 0),
        };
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
        // Counting the leader's own copy early would commit at once.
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
        assert_eq!(leader.role(), Role::Follower);
    }

    fn ent(term: u64, index: u64) -> Entry {
        Entry::normal(term, index, vec![index as u8])
    }

    #[test]
    fn stale_append_below_snapshot_is_ignored() {
        // A late append for entries already snapshotted must not panic or rewrite them.
        let mut n = node(2, &[1, 2, 3]);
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
        let ack = n.take_messages();
        assert!(matches!(
            ack.last().map(|m| &m.body),
            Some(MessageBody::AppendEntriesResp { success: true, match_index: 64, .. })
        ));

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

    /// Its predecessor may have left a membership change uncommitted.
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

        let idx = n.propose_conf_change(ConfChange::AddNode(2)).unwrap();
        assert_eq!(n.voters(), &[1, 2]);
        assert!(idx >= 1);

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
        let restarted = RaftNode::new(Config::new(1, vec![1]), storage);
        assert_eq!(restarted.voters(), &[1, 2], "membership recovered from the log");
    }
}
