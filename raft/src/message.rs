//! Raft messages, independent of any transport. They mirror `raft.proto`.

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EntryType {
    #[default]
    Normal,
    ConfChange,
}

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

/// Changing one member at a time keeps the old and new majorities overlapping. A learner receives
/// the log but never votes or counts toward a majority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfChange {
    AddNode(u64),
    RemoveNode(u64),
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

    /// The full membership is recorded, so a new replica that never saw the initial config can
    /// adopt it.
    ///
    /// Layout: `[op:u8][node_id:u64][nv:u32][voter:u64 * nv][nl:u32][learner:u64 * nl]`,
    /// big-endian, with op 1 = add, 2 = remove, 3 = add-learner.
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

    /// `(change, resulting voters, resulting learners)`. Older entries have no learner section.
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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HardState {
    pub current_term: u64,
    pub voted_for: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub from: u64,
    pub to: u64,
    pub term: u64,
    pub body: MessageBody,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessageBody {
    /// With `pre`, only ask whether the receiver would vote, before raising anyone's term.
    RequestVote {
        last_log_index: u64,
        last_log_term: u64,
        pre: bool,
    },
    RequestVoteResp { granted: bool, pre: bool },
    /// A heartbeat when `entries` is empty. `read_round` is echoed in the response: only acks of a
    /// read's own round or later prove the node still leads.
    AppendEntries {
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<Entry>,
        leader_commit: u64,
        read_round: u64,
    },
    AppendEntriesResp { success: bool, match_index: u64, read_round: u64 },
    /// Sent when the leader has compacted entries the follower still needs.
    InstallSnapshot {
        last_included_index: u64,
        last_included_term: u64,
        conf_state: Vec<u64>,
        learners: Vec<u64>,
        data: Vec<u8>,
    },
    InstallSnapshotResp { match_index: u64 },
    /// Tells a transfer target to campaign now (dissertation §3.10).
    TimeoutNow,
}
