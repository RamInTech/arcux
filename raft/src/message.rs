//! Raft messages, independent of any transport. They mirror `raft.proto`, field name for field
//! name, and the transport converts between the two.

/// What a log entry carries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EntryType {
    #[default]
    Normal,
    ConfChange,
}

/// A single Raft log entry. `index` is 1-based and contiguous, and `term` is the leader's term when
/// it created the entry. `data` is an opaque state-machine command, or an encoded [`ConfChange`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub term: u64,
    pub index: u64,
    pub entry_type: EntryType,
    pub data: Vec<u8>,
}

impl Entry {
    pub fn normal(term: u64, index: u64, data: Vec<u8>) -> Self {
        Self { term, index, entry_type: EntryType::Normal, data }
    }
}

/// A single-server membership change (Raft dissertation §4.1). Changing exactly one member at a
/// time keeps the old and new majorities overlapping, so joint consensus is not needed.
///
/// A learner receives the log but never votes, campaigns or counts toward the commit majority, so
/// adding a cold replica cannot stall commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfChange {
    /// Add `id` as a voter, or promote it if it is a learner.
    AddNode(u64),
    /// Remove `id`, whether voter or learner.
    RemoveNode(u64),
    /// Add `id` as a learner. A no-op if it is already a voter.
    AddLearner(u64),
}

impl ConfChange {
    pub fn node_id(&self) -> u64 {
        match self {
            ConfChange::AddNode(id) | ConfChange::RemoveNode(id) | ConfChange::AddLearner(id) => {
                *id
            }
        }
    }

    /// Encode the operation and the resulting membership as an entry payload. The full membership
    /// is recorded, not just the delta, so a new replica that never saw the initial config can
    /// adopt it.
    ///
    /// Layout: `[op:u8][node_id:u64 BE][nv:u32 BE][voter:u64 BE * nv]
    /// [nl:u32 BE][learner:u64 BE * nl]`, with op 1 = add, 2 = remove, 3 = add-learner.
    pub fn encode(&self, voters: &[u64], learners: &[u64]) -> Vec<u8> {
        let (op, id) = match self {
            ConfChange::AddNode(id) => (1u8, *id),
            ConfChange::RemoveNode(id) => (2u8, *id),
            ConfChange::AddLearner(id) => (3u8, *id),
        };
        let mut b = Vec::with_capacity(17 + (voters.len() + learners.len()) * 8);
        b.push(op);
        b.extend_from_slice(&id.to_be_bytes());
        b.extend_from_slice(&(voters.len() as u32).to_be_bytes());
        for v in voters {
            b.extend_from_slice(&v.to_be_bytes());
        }
        b.extend_from_slice(&(learners.len() as u32).to_be_bytes());
        for l in learners {
            b.extend_from_slice(&l.to_be_bytes());
        }
        b
    }

    /// Inverse of [`encode`](Self::encode): `(change, resulting voters, resulting learners)`.
    /// `None` if the payload is malformed. A missing learner section (older entries) decodes as no
    /// learners.
    pub fn decode(bytes: &[u8]) -> Option<(ConfChange, Vec<u64>, Vec<u64>)> {
        if bytes.len() < 13 {
            return None;
        }
        let id = u64::from_be_bytes(bytes[1..9].try_into().ok()?);
        let cc = match bytes[0] {
            1 => ConfChange::AddNode(id),
            2 => ConfChange::RemoveNode(id),
            3 => ConfChange::AddLearner(id),
            _ => return None,
        };
        let mut p = 13;
        let nv = u32::from_be_bytes(bytes[9..13].try_into().ok()?) as usize;
        let mut voters = Vec::with_capacity(nv);
        for _ in 0..nv {
            if p + 8 > bytes.len() {
                return None;
            }
            voters.push(u64::from_be_bytes(bytes[p..p + 8].try_into().ok()?));
            p += 8;
        }
        let mut learners = Vec::new();
        if p + 4 <= bytes.len() {
            let nl = u32::from_be_bytes(bytes[p..p + 4].try_into().ok()?) as usize;
            p += 4;
            for _ in 0..nl {
                if p + 8 > bytes.len() {
                    return None;
                }
                learners.push(u64::from_be_bytes(bytes[p..p + 8].try_into().ok()?));
                p += 8;
            }
        }
        Some((cc, voters, learners))
    }
}

/// The scalar state that must survive a crash (Figure 2): the current term and the vote cast in it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HardState {
    pub current_term: u64,
    pub voted_for: Option<u64>,
}

/// An addressed Raft message. `term` is the sender's term. Every message carries it because a node
/// reverts to follower on a higher term and rejects a lower one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub from: u64,
    pub to: u64,
    pub term: u64,
    pub body: MessageBody,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessageBody {
    /// Candidate to peers: ask for a vote. With `pre`, only ask whether the receiver would vote for
    /// it in `term`, before raising anyone's term.
    RequestVote {
        last_log_index: u64,
        last_log_term: u64,
        pre: bool,
    },
    RequestVoteResp { granted: bool, pre: bool },
    /// Leader to followers: replicate entries, or heartbeat when `entries` is empty.
    ///
    /// `read_round` is the leader's current ReadIndex round, echoed in the response. A read is
    /// confirmed only by acks of its own round or later, because an ack of an earlier heartbeat
    /// does not prove the node still leads.
    AppendEntries {
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<Entry>,
        leader_commit: u64,
        read_round: u64,
    },
    /// Follower to leader: the append result, the follower's new match point, and the echoed
    /// `read_round`.
    AppendEntriesResp { success: bool, match_index: u64, read_round: u64 },
    /// Leader to follower: committed state through `last_included_index`, sent when the leader has
    /// compacted entries the follower still needs. `conf_state` (voters) and `learners` give the
    /// membership as of that index.
    InstallSnapshot {
        last_included_index: u64,
        last_included_term: u64,
        conf_state: Vec<u64>,
        learners: Vec<u64>,
        data: Vec<u8>,
    },
    /// Follower to leader: its log now matches through `match_index`.
    InstallSnapshotResp { match_index: u64 },
    /// Leader to transfer target: campaign now, without waiting for the election timeout (Raft
    /// dissertation §3.10). Sent once the target's log is caught up, so it can win.
    TimeoutNow,
}
