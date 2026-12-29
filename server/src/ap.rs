//! AP (always-available) replication: leaderless, HLC-stamped, Last-Writer-Wins.
//!
//! An AP region has no Raft group. The node a client reaches stamps the write with its
//! [`Hlc`](crate::hlc::Hlc), applies it locally, sends it to the other replicas best-effort, and
//! acks without waiting for them (W=1). Writes therefore succeed even when every peer is down.
//!
//! The HLC stamp is the MVCC version, so applying a write twice is harmless, and reads return the
//! version with the highest stamp.

use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Duration;

use arcux_engine::{Engine, Error, Value};
use arcux_rpc::kv;
use arcux_rpc::kv::kv_service_client::KvServiceClient;
use tonic::transport::Channel;
use tonic::Status;

use crate::apply::committed_batch;
use crate::request_log::log_kv;
use crate::{anti_entropy, run_blocking, AppState};

/// Deadlines for calls to a peer, so one that hangs cannot hold tasks forever. A call may carry a
/// lot of data during a repair.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const CALL_TIMEOUT: Duration = Duration::from_secs(5);

/// A client that connects on first use. `None` if `addr` is not a valid URI.
fn ap_client(addr: &str) -> Option<KvServiceClient<Channel>> {
    let endpoint = Channel::from_shared(addr.to_string()).ok()?;
    let channel = endpoint.connect_timeout(CONNECT_TIMEOUT).timeout(CALL_TIMEOUT).connect_lazy();
    // A repair can return more than tonic's 4 MiB default.
    Some(KvServiceClient::new(channel).max_decoding_message_size(usize::MAX))
}

/// An AP region's lazy clients to its other replicas.
struct ApRegion {
    peers: Vec<KvServiceClient<Channel>>,
}

/// The node's AP regions, keyed by region id. Regions can be added at runtime.
pub struct ApReplication {
    regions: RwLock<HashMap<u64, ApRegion>>,
}

impl ApReplication {
    pub fn new() -> ApReplication {
        ApReplication { regions: RwLock::new(HashMap::new()) }
    }

    /// Register an AP region with its other replicas' addresses. Malformed addresses are skipped.
    pub fn insert(&self, region_id: u64, peer_addrs: &HashMap<u64, String>) {
        let peers = peer_addrs.values().filter_map(|addr| ap_client(addr)).collect();
        self.regions.write().unwrap().insert(region_id, ApRegion { peers });
    }

    pub fn hosts(&self, region_id: u64) -> bool {
        self.regions.read().unwrap().contains_key(&region_id)
    }

    pub fn region_ids(&self) -> Vec<u64> {
        self.regions.read().unwrap().keys().copied().collect()
    }

    /// Clients for the region's other replicas. Empty if the region isn't hosted.
    pub fn peers_of(&self, region_id: u64) -> Vec<KvServiceClient<Channel>> {
        self.regions.read().unwrap().get(&region_id).map(|r| r.peers.clone()).unwrap_or_default()
    }

    /// Send a write to the region's peers, each in its own task. Returns immediately; failures are
    /// ignored.
    pub fn fanout(&self, region_id: u64, key: Vec<u8>, value: Vec<u8>, is_delete: bool, hlc_ts: u64) {
        let peers = self.regions.read().unwrap().get(&region_id).map(|r| r.peers.clone());
        let Some(peers) = peers else { return };
        for client in &peers {
            let mut client = client.clone();
            let req = kv::ReplicateApRequest {
                region_id,
                key: key.clone(),
                value: value.clone(),
                is_delete,
                hlc_ts,
            };
            tokio::spawn(async move {
                let _ = client.replicate_ap(req).await; // anti-entropy repairs a missed peer
            });
        }
    }
}

impl Default for ApReplication {
    fn default() -> Self {
        ApReplication::new()
    }
}

/// What an AP region's digest was computed from: the engine's sequence number and the region epoch.
pub(crate) type DigestVersion = (u64, u64);

/// How long an AP read waits for a peer's version before answering without it.
const AP_READ_TIMEOUT: Duration = Duration::from_millis(500);

impl AppState {
    /// The id of the AP region serving `key`, or `None` if this node hosts no such region.
    pub(crate) fn ap_for(&self, key: &[u8]) -> Option<u64> {
        let ap = self.ap.as_ref()?;
        let region = self.regions.route(key)?;
        ap.hosts(region.id).then_some(region.id)
    }

    /// Write to an AP region: stamp with the HLC, apply locally, then fan out to peers without
    /// waiting. It succeeds after the local write alone (W=1), even with every peer down. Returns
    /// the HLC timestamp, which is also the write's Last-Writer-Wins rank.
    pub(crate) async fn ap_write(&self, region_id: u64, key: Vec<u8>, value: Value) -> Result<u64, Status> {
        let is_delete = value.is_delete();
        let raw_value = match &value {
            Value::Put(v) => v.clone(),
            Value::Delete => Vec::new(),
        };
        let (engine, hlc, k) = (self.engine.clone(), self.hlc.clone(), key.clone());
        let ts = run_blocking(move || {
            let mut ts = hlc.now();
            // The clock starts over with the process. If the wall clock moved back meanwhile, the
            // new stamp would lose to the version already stored.
            if let Some(newest) = engine.newest_commit_ts(&k)?.filter(|newest| *newest >= ts) {
                hlc.observe(newest);
                ts = hlc.now();
            }
            engine.write(committed_batch(&k, &value, ts, ts)).map(|_| ts)
        })
        .await?
        .map_err(|e| Status::internal(format!("ap local write: {e}")))?;
        log_kv(&self.tables.snapshot(), region_id, self.node_id, "AP write (local, fanning out)", &key, ts);
        if let Some(ap) = &self.ap {
            ap.fanout(region_id, key, raw_value, is_delete, ts);
        }
        Ok(ts)
    }

    /// Apply an AP version received from a peer, first moving our HLC past its timestamp. It is
    /// idempotent, because the timestamp is part of the MVCC key.
    pub(crate) async fn ap_apply(&self, key: Vec<u8>, value: Value, hlc_ts: u64) -> Result<(), Status> {
        self.hlc.observe(hlc_ts);
        let region_id = self.regions.route(&key).map(|r| r.id).unwrap_or(0);
        log_kv(&self.tables.snapshot(), region_id, self.node_id, "AP replicated (from peer)", &key, hlc_ts);
        let batch = committed_batch(&key, &value, hlc_ts, hlc_ts);
        // The sender's copy is already durable, and is the one its client was promised.
        let engine = Engine::without_sync(&self.engine);
        run_blocking(move || engine.write(batch))
            .await?
            .map_err(|e| Status::internal(format!("ap apply: {e}")))?;
        Ok(())
    }

    /// Run one anti-entropy pass over every AP region hosted here. For each peer: compare Merkle
    /// digests, fetch only the buckets that differ, and adopt the versions newer than ours.
    ///
    /// It only pulls, so it heals this node alone. The cluster converges because every node runs
    /// it.
    pub async fn reconcile_ap_once(&self) {
        let Some(ap) = &self.ap else { return };
        for region_id in ap.region_ids() {
            let Some(region) = self.regions.by_id(region_id) else { continue };
            for mut peer in ap.peers_of(region_id) {
                let Ok(resp) = peer.ap_digest(kv::ApDigestRequest { region_id }).await else {
                    continue; // unreachable peer — try it next pass
                };
                let leaves = resp.into_inner().leaves;
                if leaves.len() != anti_entropy::LEAVES {
                    continue;
                }
                let Ok(local_digest) = self.ap_digest(&region).await else { continue };
                let buckets = anti_entropy::diff(&local_digest, &anti_entropy::Digest { leaves });
                if buckets.is_empty() {
                    continue; // identical
                }
                let req = kv::ApFetchRequest {
                    region_id,
                    buckets: buckets.iter().map(|b| *b as u32).collect(),
                    keys: vec![],
                };
                let Ok(fetched) = peer.ap_fetch(req).await else { continue };
                let engine = self.engine.clone();
                let (start, end) = (region.start.clone(), region.end.clone());
                let Ok(Ok(local)) = run_blocking(move || engine.scan_versions(&start, &end, 0)).await else {
                    continue;
                };
                let local_map: HashMap<Vec<u8>, u64> = local.into_iter().map(|(k, ts, _, _)| (k, ts)).collect();
                let remote: Vec<anti_entropy::Version> =
                    fetched.into_inner().entries.iter().map(from_ap_entry).collect();
                for v in anti_entropy::to_adopt(&local_map, &remote) {
                    let value = if v.is_delete { Value::Delete } else { Value::Put(v.value) };
                    let _ = self.ap_apply(v.key, value, v.version).await;
                }
            }
        }
    }

    /// The Merkle digest of an AP region's data. It is kept until the next write to this node, so an
    /// idle node does not read all its data on every pass.
    pub(crate) async fn ap_digest(&self, region: &arcux_pd::Region) -> Result<anti_entropy::Digest, Status> {
        // Read the sequence number first: a write during the scan then makes the result look old.
        let version = (self.engine.last_seq(), region.epoch);
        if let Some((at, digest)) = self.ap_digests.lock().expect("digests poisoned").get(&region.id) {
            if *at == version {
                return Ok(digest.clone());
            }
        }
        let engine = self.engine.clone();
        let (start, end) = (region.start.clone(), region.end.clone());
        let digest = run_blocking(move || {
            let versions = engine.scan_versions(&start, &end, 0)?;
            Ok::<_, Error>(anti_entropy::digest(&versions.iter().map(to_ae_version).collect::<Vec<_>>()))
        })
        .await?
        .map_err(|e| Status::internal(format!("ap digest scan: {e}")))?;
        self.ap_digests.lock().expect("digests poisoned").insert(region.id, (version, digest.clone()));
        Ok(digest)
    }

    /// Read an AP key with read-repair: take the newest version (highest HLC) among this node and
    /// its peers, adopt it locally if a peer was ahead, and push it to peers that were behind.
    ///
    /// Peers are asked together. One that fails or does not answer in time is skipped.
    /// The inner result is `None` if the key is absent or deleted.
    pub(crate) async fn ap_read_repair(&self, region_id: u64, key: &[u8]) -> Result<Result<Option<Vec<u8>>, Error>, Status> {
        let engine = self.engine.clone();
        let k = key.to_vec();
        let local = match run_blocking(move || {
            let mut succ = k.clone();
            succ.push(0);
            engine.scan_versions(&k, &succ, 1)
        })
        .await?
        {
            Ok(v) => v.into_iter().next().map(|(_, ts, val, del)| (ts, val, del)),
            Err(e) => return Ok(Err(e)),
        };
        let local_ts = local.as_ref().map(|(ts, _, _)| *ts);

        let mut best = local;
        let mut peer_states = Vec::new(); // (peer client, that peer's version ts)
        let peers = self.ap.as_ref().map(|ap| ap.peers_of(region_id)).unwrap_or_default();
        let asked: Vec<_> = peers
            .into_iter()
            .map(|peer| {
                let req = kv::ApFetchRequest { region_id, buckets: vec![], keys: vec![key.to_vec()] };
                let mut client = peer.clone();
                let answer = tokio::spawn(async move {
                    tokio::time::timeout(AP_READ_TIMEOUT, client.ap_fetch(req)).await
                });
                (peer, answer)
            })
            .collect();
        for (peer, answer) in asked {
            let ver = match answer.await {
                Ok(Ok(Ok(r))) => {
                    r.into_inner().entries.into_iter().next().map(|e| (e.hlc, e.value, e.is_delete))
                }
                _ => None, // unreachable or too slow
            };
            if let Some((ts, val, del)) = &ver {
                if best.as_ref().is_none_or(|(b, _, _)| *ts > *b) {
                    best = Some((*ts, val.clone(), *del));
                }
            }
            peer_states.push((peer, ver.map(|(ts, _, _)| ts)));
        }

        let Some((best_ts, best_val, best_del)) = best else {
            return Ok(Ok(None));
        };

        if local_ts.is_none_or(|lt| best_ts > lt) {
            let value = if best_del { Value::Delete } else { Value::Put(best_val.clone()) };
            self.ap_apply(key.to_vec(), value, best_ts).await?;
        }
        // Push to every peer that was behind or did not answer, without delaying the read.
        for (mut peer, pts) in peer_states {
            if pts.is_none_or(|t| best_ts > t) {
                let req = kv::ReplicateApRequest {
                    region_id,
                    key: key.to_vec(),
                    value: best_val.clone(),
                    is_delete: best_del,
                    hlc_ts: best_ts,
                };
                tokio::spawn(async move {
                    let _ = peer.replicate_ap(req).await;
                });
            }
        }
        Ok(Ok(if best_del { None } else { Some(best_val) }))
    }
}

fn to_ae_version(t: &(Vec<u8>, u64, Vec<u8>, bool)) -> anti_entropy::Version {
    let (key, ts, value, is_delete) = t;
    anti_entropy::Version {
        key: key.clone(),
        version: *ts,
        value: value.clone(),
        is_delete: *is_delete,
    }
}

fn from_ap_entry(e: &kv::ApEntry) -> anti_entropy::Version {
    anti_entropy::Version {
        key: e.key.clone(),
        version: e.hlc,
        value: e.value.clone(),
        is_delete: e.is_delete,
    }
}
