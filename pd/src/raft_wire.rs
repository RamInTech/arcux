//! Raft over gRPC: the client side, and conversions between core messages and `raft.proto`. Shared
//! by PD's own group and the data nodes' region groups.
//!
//! The core ([`arcux_raft`]) is transport-free; this is the only module that maps its [`Message`]
//! and [`Entry`] to the wire.
//!
//! - **Server side**: a request becomes a [`Message`] to `step`, and the node's reply becomes the
//!   response.
//! - **Sender side**: an outbound [`Message`] becomes a request, and the response becomes a
//!   [`Message`] to `step` back in.
//!
//! `term` is always the sender's term. The proto does not carry the receiver's id, so the caller
//! supplies it (`self_id` / `peer`).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arcux_raft::{Entry, EntryType, Message, MessageBody};
use arcux_rpc::raft;
use arcux_rpc::raft::raft_service_client::RaftServiceClient;
use tokio::sync::mpsc::UnboundedReceiver;
use tonic::transport::Channel;

/// PD's fixed Raft group id. PD nodes serve only this group, so it cannot collide with a region's.
pub const PD_GROUP_ID: u64 = 0;

/// Deadlines on calls to a peer. A frozen peer accepts connections but never answers, so without
/// one the tasks waiting for it pile up forever. Giving up is safe: the next heartbeat carries the
/// same state. A snapshot holds a whole region, so it gets far longer.
const RPC_TIMEOUT: Duration = Duration::from_secs(1);
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(60);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

/// Peer id → its address and client. Shared with [`run_sender`], so a peer can be added or moved
/// while the group runs.
pub type Peers = Arc<Mutex<HashMap<u64, (String, RaftServiceClient<Channel>)>>>;

/// Make `peer` reachable at `address`. Connects on first use.
pub fn set_peer(peers: &Peers, peer: u64, address: &str) {
    let mut peers = peers.lock().unwrap();
    if peers.get(&peer).is_some_and(|(known, _)| known == address) {
        return;
    }
    match Channel::from_shared(address.to_string()) {
        Ok(endpoint) => {
            let channel = endpoint.connect_timeout(CONNECT_TIMEOUT).connect_lazy();
            peers.insert(peer, (address.to_string(), RaftServiceClient::new(channel)));
        }
        Err(e) => eprintln!("raft: bad peer address {address}: {e}"),
    }
}

/// Set while a group's tick waits in its queue.
pub type TickQueued = Arc<AtomicBool>;

/// Call `send` once per `period` until it returns `false`, skipping ticks while one is still queued.
///
/// A group stuck in a slow fsync would otherwise find a pile of ticks, take them for a long silence
/// from its leader, and start an election before reading the messages behind them. The group must
/// clear `queued` when it takes the tick.
pub async fn run_ticker(period: Duration, queued: TickQueued, send: impl Fn() -> bool) {
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        if !queued.swap(true, Ordering::AcqRel) && !send() {
            break;
        }
    }
}

/// Ship a group's outbound messages and hand each peer's answer to `on_reply`. Each call has its own
/// task, so a slow peer never blocks the others; the core tolerates the reordering and duplication.
pub async fn run_sender(
    group_id: u64,
    peers: Peers,
    mut outbound: UnboundedReceiver<Message>,
    on_reply: impl Fn(Message) + Clone + Send + 'static,
) {
    // Peers being sent a snapshot. The core sends it again if the answer is slow, but a second copy
    // would only slow down the first.
    let installing: Arc<Mutex<HashSet<u64>>> = Arc::default();
    while let Some(m) = outbound.recv().await {
        let peer = m.to;
        let Some((_, client)) = peers.lock().unwrap().get(&peer).cloned() else { continue };
        let is_snapshot = matches!(m.body, MessageBody::InstallSnapshot { .. });
        if is_snapshot && !installing.lock().unwrap().insert(peer) {
            continue;
        }
        let (on_reply, installing) = (on_reply.clone(), installing.clone());
        tokio::spawn(async move {
            let limit = if is_snapshot { SNAPSHOT_TIMEOUT } else { RPC_TIMEOUT };
            let reply = tokio::time::timeout(limit, exchange(client, &m, group_id)).await;
            if is_snapshot {
                installing.lock().unwrap().remove(&peer);
            }
            if let Ok(Some(reply)) = reply {
                on_reply(reply);
            }
        });
    }
}

/// Send one outbound message as its RPC. Returns the peer's answer as a message to `step` back in,
/// or `None` if the call failed or has no answer.
async fn exchange(
    mut client: RaftServiceClient<Channel>,
    m: &Message,
    group_id: u64,
) -> Option<Message> {
    let (peer, self_id) = (m.to, m.from);
    match &m.body {
        MessageBody::RequestVote { pre, .. } => {
            let resp = client.request_vote(vote_request(m, group_id)).await.ok()?;
            Some(vote_response_to_msg(&resp.into_inner(), peer, self_id, *pre))
        }
        MessageBody::AppendEntries { .. } => {
            let resp = client.append_entries(append_request(m, group_id)).await.ok()?;
            // Server-streaming: the first message is the follower's reply.
            let first = resp.into_inner().message().await.ok()??;
            Some(append_response_to_msg(&first, peer, self_id))
        }
        MessageBody::InstallSnapshot { last_included_index, .. } => {
            let resp = client.install_snapshot(install_snapshot_request(m, group_id)).await.ok()?;
            Some(install_snapshot_response_to_msg(
                &resp.into_inner(),
                peer,
                self_id,
                *last_included_index,
            ))
        }
        // No answer to feed back: the target's election is the visible effect.
        MessageBody::TimeoutNow => {
            let _ = client.timeout_now(timeout_now_request(m, group_id)).await;
            None
        }
        // Responses are returned by the RPCs above, never sent outbound.
        MessageBody::RequestVoteResp { .. }
        | MessageBody::AppendEntriesResp { .. }
        | MessageBody::InstallSnapshotResp { .. } => None,
    }
}

/// Whether `b` answers an RPC, so it is returned by that RPC and not sent on its own.
pub fn is_response(b: &MessageBody) -> bool {
    matches!(
        b,
        MessageBody::RequestVoteResp { .. }
            | MessageBody::AppendEntriesResp { .. }
            | MessageBody::InstallSnapshotResp { .. }
    )
}

/// `entry_type` codes in `raft.proto`.
const ENTRY_NORMAL: u32 = 0;
const ENTRY_CONF_CHANGE: u32 = 1;

fn entry_to_proto(e: &Entry) -> raft::LogEntry {
    let entry_type = match e.entry_type {
        EntryType::Normal => ENTRY_NORMAL,
        EntryType::ConfChange => ENTRY_CONF_CHANGE,
    };
    raft::LogEntry { term: e.term, index: e.index, data: e.data.clone(), entry_type }
}

fn entry_from_proto(p: &raft::LogEntry) -> Entry {
    let entry_type = if p.entry_type == ENTRY_CONF_CHANGE {
        EntryType::ConfChange
    } else {
        EntryType::Normal
    };
    Entry { term: p.term, index: p.index, entry_type, data: p.data.clone() }
}

// ---- outbound Message → request (sender side) ----------------------------------------
// Each request carries `group_id` so the receiver can route it to the region's group. These
// functions panic if the message is not the matching variant.

pub fn vote_request(m: &Message, group_id: u64) -> raft::RequestVoteRequest {
    match &m.body {
        MessageBody::RequestVote { last_log_index, last_log_term, pre } => raft::RequestVoteRequest {
            term: m.term,
            candidate_id: m.from,
            last_log_index: *last_log_index,
            last_log_term: *last_log_term,
            group_id,
            pre_vote: *pre,
        },
        _ => unreachable!("vote_request on a non-RequestVote message"),
    }
}

pub fn append_request(m: &Message, group_id: u64) -> raft::AppendEntriesRequest {
    match &m.body {
        MessageBody::AppendEntries {
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
            read_round,
        } => {
            raft::AppendEntriesRequest {
                term: m.term,
                leader_id: m.from,
                prev_log_index: *prev_log_index,
                prev_log_term: *prev_log_term,
                entries: entries.iter().map(entry_to_proto).collect(),
                leader_commit: *leader_commit,
                group_id,
                read_round: *read_round,
            }
        }
        _ => unreachable!("append_request on a non-AppendEntries message"),
    }
}

pub fn install_snapshot_request(m: &Message, group_id: u64) -> raft::InstallSnapshotRequest {
    match &m.body {
        MessageBody::InstallSnapshot {
            last_included_index,
            last_included_term,
            conf_state,
            learners,
            data,
        } => raft::InstallSnapshotRequest {
            term: m.term,
            leader_id: m.from,
            last_included_index: *last_included_index,
            last_included_term: *last_included_term,
            data: data.clone(),
            group_id,
            conf_state: conf_state.clone(),
            learners: learners.clone(),
        },
        _ => unreachable!("install_snapshot_request on a non-InstallSnapshot message"),
    }
}

pub fn timeout_now_request(m: &Message, group_id: u64) -> raft::TimeoutNowRequest {
    match &m.body {
        MessageBody::TimeoutNow => {
            raft::TimeoutNowRequest { term: m.term, leader_id: m.from, group_id }
        }
        _ => unreachable!("timeout_now_request on a non-TimeoutNow message"),
    }
}

// ---- inbound request → Message (server side) -----------------------------------------

pub fn vote_request_to_msg(req: &raft::RequestVoteRequest, self_id: u64) -> Message {
    Message {
        from: req.candidate_id,
        to: self_id,
        term: req.term,
        body: MessageBody::RequestVote {
            last_log_index: req.last_log_index,
            last_log_term: req.last_log_term,
            pre: req.pre_vote,
        },
    }
}

pub fn append_request_to_msg(req: &raft::AppendEntriesRequest, self_id: u64) -> Message {
    Message {
        from: req.leader_id,
        to: self_id,
        term: req.term,
        body: MessageBody::AppendEntries {
            prev_log_index: req.prev_log_index,
            prev_log_term: req.prev_log_term,
            entries: req.entries.iter().map(entry_from_proto).collect(),
            leader_commit: req.leader_commit,
            read_round: req.read_round,
        },
    }
}

pub fn install_snapshot_request_to_msg(req: &raft::InstallSnapshotRequest, self_id: u64) -> Message {
    Message {
        from: req.leader_id,
        to: self_id,
        term: req.term,
        body: MessageBody::InstallSnapshot {
            last_included_index: req.last_included_index,
            last_included_term: req.last_included_term,
            conf_state: req.conf_state.clone(),
            learners: req.learners.clone(),
            data: req.data.clone(),
        },
    }
}

pub fn timeout_now_request_to_msg(req: &raft::TimeoutNowRequest, self_id: u64) -> Message {
    Message { from: req.leader_id, to: self_id, term: req.term, body: MessageBody::TimeoutNow }
}

// ---- reply Message → response (server side) ------------------------------------------

/// A missing or unexpected reply becomes "not granted".
pub fn vote_response(reply: Option<&Message>) -> raft::RequestVoteResponse {
    match reply.map(|m| (&m.body, m.term)) {
        Some((MessageBody::RequestVoteResp { granted, .. }, term)) => {
            raft::RequestVoteResponse { term, vote_granted: *granted }
        }
        _ => raft::RequestVoteResponse { term: 0, vote_granted: false },
    }
}

pub fn append_response(reply: Option<&Message>) -> raft::AppendEntriesResponse {
    match reply.map(|m| (&m.body, m.term)) {
        Some((MessageBody::AppendEntriesResp { success, match_index, read_round }, term)) => {
            raft::AppendEntriesResponse {
                term,
                success: *success,
                match_index: *match_index,
                read_round: *read_round,
            }
        }
        _ => raft::AppendEntriesResponse { term: 0, success: false, match_index: 0, read_round: 0 },
    }
}

/// The response carries only `term`. The sender already knows the match index: it is the
/// `last_included_index` it sent.
pub fn install_snapshot_response(reply: Option<&Message>) -> raft::InstallSnapshotResponse {
    raft::InstallSnapshotResponse { term: reply.map(|m| m.term).unwrap_or(0) }
}

// ---- response → Message (sender side, fed back in) -----------------------------------

/// `pre` tells whether the request was a pre-vote; the response does not repeat it.
pub fn vote_response_to_msg(resp: &raft::RequestVoteResponse, peer: u64, self_id: u64, pre: bool) -> Message {
    Message {
        from: peer,
        to: self_id,
        term: resp.term,
        body: MessageBody::RequestVoteResp { granted: resp.vote_granted, pre },
    }
}

pub fn append_response_to_msg(
    resp: &raft::AppendEntriesResponse,
    peer: u64,
    self_id: u64,
) -> Message {
    Message {
        from: peer,
        to: self_id,
        term: resp.term,
        body: MessageBody::AppendEntriesResp {
            success: resp.success,
            match_index: resp.match_index,
            read_round: resp.read_round,
        },
    }
}

/// Rebuild the follower's snapshot ack. `sent_index` is the `last_included_index` that was sent,
/// which is now the follower's `match_index`.
pub fn install_snapshot_response_to_msg(
    resp: &raft::InstallSnapshotResponse,
    peer: u64,
    self_id: u64,
    sent_index: u64,
) -> Message {
    Message {
        from: peer,
        to: self_id,
        term: resp.term,
        body: MessageBody::InstallSnapshotResp { match_index: sent_index },
    }
}

#[cfg(test)]
mod tests {
    use arcux_rpc::raft::raft_service_server::{RaftService, RaftServiceServer};
    use tonic::{Request, Response, Status};

    use super::*;

    #[test]
    fn vote_round_trips_through_the_wire() {
        let out = Message {
            from: 2,
            to: 1,
            term: 5,
            body: MessageBody::RequestVote { last_log_index: 9, last_log_term: 4, pre: true },
        };
        let req = vote_request(&out, 7);
        assert_eq!((req.candidate_id, req.term, req.last_log_index, req.group_id), (2, 5, 9, 7));
        let msg = vote_request_to_msg(&req, 1);
        assert_eq!(msg, out);
    }

    #[test]
    fn append_round_trips_with_entries() {
        let out = Message {
            from: 1,
            to: 3,
            term: 7,
            body: MessageBody::AppendEntries {
                prev_log_index: 2,
                prev_log_term: 6,
                entries: vec![Entry::normal(7, 3, b"x".to_vec())],
                leader_commit: 2,
                read_round: 5,
            },
        };
        let req = append_request(&out, 4);
        assert_eq!((req.leader_id, req.entries.len(), req.group_id), (1, 1, 4));
        assert_eq!(append_request_to_msg(&req, 3), out);
    }

    #[test]
    fn install_snapshot_round_trips() {
        let out = Message {
            from: 1,
            to: 2,
            term: 9,
            body: MessageBody::InstallSnapshot {
                last_included_index: 42,
                last_included_term: 8,
                conf_state: vec![1, 2, 3],
                learners: vec![4],
                data: b"state".to_vec(),
            },
        };
        let req = install_snapshot_request(&out, 3);
        assert_eq!((req.leader_id, req.last_included_index, req.group_id), (1, 42, 3));
        assert_eq!(install_snapshot_request_to_msg(&req, 2), out);

        // The reply carries only `term`; the sender restores match_index = 42.
        let reply = Message {
            from: 2,
            to: 1,
            term: 9,
            body: MessageBody::InstallSnapshotResp { match_index: 42 },
        };
        let resp = install_snapshot_response(Some(&reply));
        assert_eq!(resp.term, 9);
        assert_eq!(install_snapshot_response_to_msg(&resp, 2, 1, 42), reply);
    }

    #[test]
    fn responses_convert_both_ways() {
        let reply = Message {
            from: 3,
            to: 1,
            term: 7,
            body: MessageBody::AppendEntriesResp { success: true, match_index: 3, read_round: 5 },
        };
        let resp = append_response(Some(&reply));
        assert!(resp.success && resp.match_index == 3);
        let back = append_response_to_msg(&resp, 3, 1);
        assert_eq!(back, reply);
    }

    /// A peer that takes longer than [`RPC_TIMEOUT`] to install a snapshot, and counts them.
    #[derive(Clone, Default)]
    struct SlowPeer(Arc<Mutex<usize>>);

    #[tonic::async_trait]
    impl RaftService for SlowPeer {
        type AppendEntriesStream = tokio_stream::Empty<Result<raft::AppendEntriesResponse, Status>>;

        async fn install_snapshot(
            &self,
            _: Request<raft::InstallSnapshotRequest>,
        ) -> Result<Response<raft::InstallSnapshotResponse>, Status> {
            *self.0.lock().unwrap() += 1;
            tokio::time::sleep(RPC_TIMEOUT + Duration::from_millis(300)).await;
            Ok(Response::new(raft::InstallSnapshotResponse { term: 1 }))
        }
        async fn request_vote(
            &self,
            _: Request<raft::RequestVoteRequest>,
        ) -> Result<Response<raft::RequestVoteResponse>, Status> {
            unimplemented!()
        }
        async fn append_entries(
            &self,
            _: Request<raft::AppendEntriesRequest>,
        ) -> Result<Response<Self::AppendEntriesStream>, Status> {
            unimplemented!()
        }
        async fn timeout_now(
            &self,
            _: Request<raft::TimeoutNowRequest>,
        ) -> Result<Response<raft::TimeoutNowResponse>, Status> {
            unimplemented!()
        }
    }

    /// A snapshot gets longer than other calls, and is not sent twice at once.
    #[tokio::test]
    async fn a_slow_snapshot_is_waited_for_and_not_duplicated() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let peer = SlowPeer::default();
        let service = RaftServiceServer::new(peer.clone()).max_decoding_message_size(usize::MAX);
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        tokio::spawn(tonic::transport::Server::builder().add_service(service).serve_with_incoming(incoming));

        let peers = Peers::default();
        set_peer(&peers, 2, &address);
        let (out_tx, out_rx) = tokio::sync::mpsc::unbounded_channel();
        let (reply_tx, mut replies) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(run_sender(1, peers, out_rx, move |reply| drop(reply_tx.send(reply))));
        for _ in 0..2 {
            let body = MessageBody::InstallSnapshot {
                last_included_index: 1,
                last_included_term: 1,
                conf_state: vec![1, 2],
                learners: vec![],
                data: vec![0; 5 << 20],
            };
            out_tx.send(Message { from: 1, to: 2, term: 1, body }).unwrap();
        }
        assert!(tokio::time::timeout(Duration::from_secs(5), replies.recv()).await.unwrap().is_some());
        assert_eq!(*peer.0.lock().unwrap(), 1);
    }

    /// A group that is not taking its ticks finds one when it returns, not all it missed.
    #[tokio::test]
    async fn at_most_one_tick_is_queued() {
        let (tx, mut ticks) = tokio::sync::mpsc::unbounded_channel();
        let queued = TickQueued::default();
        tokio::spawn(run_ticker(Duration::from_millis(2), queued.clone(), move || tx.send(()).is_ok()));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(ticks.try_recv().is_ok());
        assert!(ticks.try_recv().is_err(), "the others were skipped");

        queued.store(false, Ordering::Release);
        assert!(tokio::time::timeout(Duration::from_secs(5), ticks.recv()).await.is_ok(), "it goes on");
    }
}
