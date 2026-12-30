//! Which regions this node hosts: heartbeats to PD, adopting its assignment, and starting groups.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use arcux_pd::Region;
use arcux_raft_wal::WalStorage;
use arcux_rpc::pd;
use tonic::Status;

use crate::apply::{make_apply, make_restore, make_snapshot};
use crate::clock::PdClock;
use crate::multiraft::{Regime, RegionPlacement};
use crate::raft_group::{self, GroupOptions, RaftGroup};
use crate::{catalog, pd_link, upreplicate, AppState, PdHandle, DEFAULT_RAFT_TICK_MS};

struct Assignment {
    regions: Vec<arcux_pd::ReplicaSet>,
    tables: Vec<catalog::Table>,
    nodes: HashMap<u64, String>,
    version: u64,
    /// `arcux-pd --replicas N`; 0 if PD does not say.
    replicas: u32,
}

impl AppState {
    /// Register with PD, adopt its assignment, and take every CP timestamp from it. `pd_endpoint`
    /// may be a comma-separated list.
    ///
    /// Call it before [`serve_on`](crate::serve_on): a local timestamp could match another node's,
    /// and Percolator identifies a transaction by its `start_ts`.
    pub async fn attach_pd(
        &self,
        pd_endpoint: String,
        address: String,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let link = Arc::new(pd_link::PdLink::parse(&pd_endpoint)?);
        let handle = PdHandle {
            link: link.clone(),
            node_id: self.node_id,
            address,
        };
        if self.pd.set(handle).is_err() {
            return Err("attach_pd: this node is already connected to PD".into());
        }
        *self.clock.write().expect("clock poisoned") = Arc::new(PdClock::new(link));
        // Show PD's own message, not a debug-printed status.
        self.heartbeat().await.map_err(|e| match e.downcast::<Status>() {
            Ok(s) => s.message().to_string().into(),
            Err(other) => other,
        })
    }

    /// Report this node's regions to PD and adopt what it assigns. Does nothing without PD.
    pub async fn heartbeat(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.pd.get().is_some() {
            self.reconcile().await?;
            // On every beat, not only when the catalog changes: a learner is promoted on a later
            // pass.
            self.drive_membership().await;
        }
        Ok(())
    }

    /// Adopt PD's assignment and return the catalog version now applied.
    ///
    /// Groups start before the routes are installed, so a key never routes to a region with no
    /// group. A replica removed from its region is stopped, but its log stays: it holds this node's
    /// votes.
    pub async fn reconcile(&self) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        let applied = || self.applied_catalog_version.load(Ordering::SeqCst);
        let Some(pd) = self.pd.get() else { return Ok(applied()) };

        let Assignment { regions: assigned, tables, nodes, version, replicas } =
            self.fetch_assignment(pd).await?;
        let _reconciling = self.reconciling.lock().await;
        // Version 0 means PD holds no catalog. An older version is a delayed reply.
        if version == 0 || version < applied() {
            return Ok(applied());
        }
        self.stop_removed_replicas(&assigned).await?;
        if version == applied() {
            return Ok(version);
        }

        // Tables first: a region not hosted yet is a retryable error, but an unknown table is not.
        self.tables.install(tables);
        self.adopt_addresses(nodes);
        *self.desired.write().expect("desired poisoned") =
            assigned.iter().map(|rs| (rs.region.id, rs.desired.clone())).collect();

        // Check for an existing group first: building one opens a WAL and spawns a thread.
        let mut wanted: Vec<Region> = Vec::with_capacity(assigned.len());
        let mut founded_cp: Vec<u64> = Vec::new();
        for rs in &assigned {
            let id = rs.region.id;
            // Not ours. Keep the route while its replica runs, so PD goes on telling us about it.
            if !self.is_replica(rs) && self.raft_group(id).is_none() {
                continue;
            }
            wanted.push(rs.region.clone());
            match rs.regime {
                arcux_pd::Regime::Ap => {
                    if let Some(ap) = self.ap.as_ref() {
                        // Register again every time, because the replica set grows as nodes join.
                        ap.insert(id, &self.peers_among(&rs.desired));
                    }
                }
                arcux_pd::Regime::Cp => {
                    let already = self.raft.as_ref().and_then(|mr| mr.group(id)).is_some();
                    if already {
                        continue;
                    }
                    if rs.voters.contains(&self.node_id) {
                        self.start_cp_group(
                            id,
                            rs.region.start.clone(),
                            rs.region.end.clone(),
                            rs.voters.clone(),
                            self.peers(),
                        )?;
                        // Printed once per founding: it explains why a lone node elects itself.
                        if let Some(note) = upreplicate::under_replicated_note(
                            &rs.voters,
                            &rs.desired,
                            replicas as usize,
                        ) {
                            eprintln!(
                                "[raft region {id}] node {}: founded with {note}",
                                self.node_id
                            );
                        }
                        founded_cp.push(id);
                    } else if rs.desired.contains(&self.node_id) {
                        // Join blank and wait for the leader. Founding with its own voters would
                        // cause a split brain.
                        self.host_region(RegionPlacement {
                            region_id: id,
                            start: rs.region.start.clone(),
                            end: rs.region.end.clone(),
                            epoch: rs.region.epoch,
                            regime: Regime::Cp,
                            voters: Vec::new(),
                            peers: self.peers(),
                        })?;
                    }
                }
            }
        }

        self.regions.adopt(wanted)?;
        self.applied_catalog_version.store(version, Ordering::SeqCst);

        // The lowest-numbered founding voter campaigns at once, so a new region need not wait out
        // an election timeout. Safe, because it has no data and no rival.
        for id in founded_cp {
            let is_first_voter = assigned
                .iter()
                .find(|rs| rs.region.id == id)
                .map(|rs| rs.voters.iter().min() == Some(&self.node_id))
                .unwrap_or(false);
            if is_first_voter {
                if let Some(group) = self.raft.as_ref().and_then(|mr| mr.group(id)) {
                    group.campaign().await;
                }
            }
        }
        Ok(version)
    }

    fn is_replica(&self, rs: &arcux_pd::ReplicaSet) -> bool {
        rs.voters.contains(&self.node_id) || rs.desired.contains(&self.node_id)
    }

    /// Stop each group this node was removed from while cut off, or it would campaign forever.
    ///
    /// PD's voters must be newer than anything in the group's log, which may otherwise hold the
    /// change that adds this node and needs its vote.
    async fn stop_removed_replicas(&self, assigned: &[arcux_pd::ReplicaSet]) -> std::io::Result<()> {
        let Some(mr) = self.raft.as_ref() else { return Ok(()) };
        for rs in assigned.iter().filter(|rs| !self.is_replica(rs)) {
            let id = rs.region.id;
            let Some(group) = mr.group(id).filter(|g| rs.voters_index > g.last_log_index()) else { continue };
            eprintln!("[raft region {id}] node {}: replaced while away — stopping", self.node_id);
            let kept = self.regions.list().into_iter().filter(|r| r.id != id).collect();
            self.regions.adopt(kept)?;
            mr.remove(id);
            group.stop().await;
        }
        Ok(())
    }

    async fn send_heartbeat(&self, pd: &PdHandle) -> Result<pd::HeartbeatResponse, Status> {
        let req = pd::HeartbeatRequest {
            node_id: pd.node_id,
            regions: self.reported_regions(),
            address: pd.address.clone(),
            tables: Vec::new(), // PD owns the catalog
            store_id: self.store_id.clone(),
        };
        pd.link
            .call(|mut c| {
                let req = req.clone();
                async move { c.heartbeat(req).await }
            })
            .await
    }

    async fn fetch_assignment(&self, pd: &PdHandle) -> Result<Assignment, Status> {
        let resp = self.send_heartbeat(pd).await?;
        Ok(Assignment {
            regions: resp.regions.iter().map(arcux_pd::convert::replica_set_from_proto).collect(),
            tables: resp
                .tables
                .iter()
                .map(|t| catalog::Table {
                    id: t.id,
                    name: t.name.clone(),
                    regime: arcux_pd::convert::regime_from_proto(t.regime).into(),
                })
                .collect(),
            nodes: resp.nodes.iter().map(|n| (n.node_id, n.address.clone())).collect(),
            version: resp.catalog_version,
            replicas: resp.replicas,
        })
    }

    fn reported_regions(&self) -> Vec<pd::Region> {
        self.regions
            .list()
            .iter()
            .map(|r| {
                let regime = if self.ap.as_ref().is_some_and(|ap| ap.hosts(r.id)) {
                    arcux_pd::Regime::Ap
                } else {
                    arcux_pd::Regime::Cp
                };
                // PD takes a node that reports voters for the region's leader.
                let (voters, voters_index) =
                    self.raft_group(r.id).and_then(|g| g.led_voters()).unwrap_or_default();
                let bare = arcux_pd::ReplicaSet::bare(r.clone());
                arcux_pd::convert::replica_set_to_proto(&arcux_pd::ReplicaSet { regime, voters, voters_index, ..bare })
            })
            .collect()
    }

    /// Host a new replica of an existing region. It starts with no voters, so it never campaigns
    /// until the leader adds it.
    fn host_region(
        &self,
        placement: RegionPlacement,
    ) -> Result<RaftGroup, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(g) = self.raft.as_ref().and_then(|mr| mr.group(placement.region_id)) {
            return Ok(g);
        }
        let mut regions = self.regions.list();
        regions.push(Region {
            id: placement.region_id,
            start: placement.start.clone(),
            end: placement.end.clone(),
            epoch: placement.epoch,
        });
        self.regions.adopt(regions)?;

        self.start_cp_group(placement.region_id, placement.start, placement.end, Vec::new(), placement.peers)
    }

    /// Empty `voters` means a blank replica that waits for an existing leader. Non-empty `voters`
    /// found a new region that can campaign.
    pub(crate) fn start_cp_group(
        &self,
        region_id: u64,
        start: Vec<u8>,
        end: Vec<u8>,
        voters: Vec<u64>,
        peers: HashMap<u64, String>,
    ) -> Result<RaftGroup, Box<dyn std::error::Error + Send + Sync>> {
        let mr = self.raft.as_ref().ok_or("node is not in replicated (multiraft) mode")?;
        if let Some(g) = mr.group(region_id) {
            return Ok(g);
        }
        let storage =
            WalStorage::open(self.engine.options().data_dir.join("raft").join(region_id.to_string()))?;
        let group = raft_group::start(GroupOptions {
            group_id: region_id,
            id: self.node_id,
            voters,
            peers,
            storage,
            apply: make_apply(self.engine.clone(), self.tables.clone(), self.node_id, region_id),
            snapshot: make_snapshot(
                self.engine.clone(),
                self.regions.clone(),
                region_id,
                (start.clone(), end.clone()),
            ),
            restore: make_restore(self.engine.clone(), self.regions.clone(), region_id, (start, end)),
            tick: Duration::from_millis(DEFAULT_RAFT_TICK_MS),
        });
        Ok(mr.insert(region_id, group))
    }

    /// Running Raft groups get the addresses too. An empty map changes nothing.
    fn adopt_addresses(&self, addrs: HashMap<u64, String>) {
        if addrs.is_empty() {
            return;
        }
        if let Some(mr) = self.raft.as_ref() {
            for group in mr.all() {
                for (id, addr) in addrs.iter().filter(|(id, _)| **id != self.node_id) {
                    group.add_peer(*id, addr);
                }
            }
        }
        *self.peers.write().expect("peers poisoned") = addrs;
    }

    fn peers_among(&self, ids: &[u64]) -> HashMap<u64, String> {
        let peers = self.peers();
        ids.iter()
            .filter(|id| **id != self.node_id)
            .filter_map(|id| peers.get(id).map(|a| (*id, a.clone())))
            .collect()
    }

    pub(crate) fn peers(&self) -> HashMap<u64, String> {
        self.peers.read().expect("peers poisoned").clone()
    }

    /// Move each region this node leads toward the voters PD wants, by at most one change per call.
    /// Keeps no state, so a refused change is retried on the next heartbeat.
    async fn drive_membership(&self) {
        let Some(mr) = self.raft.as_ref() else { return };
        let desired = self.desired.read().expect("desired poisoned").clone();
        for (region_id, want) in desired {
            let Some(group) = mr.group(region_id) else { continue };
            if !group.is_leader() {
                continue;
            }
            let voters = group.voters();
            let learners = group.learners();
            let Some(change) = upreplicate::next_step(
                &voters,
                &learners,
                &want,
                |id| group.peer_caught_up(id),
                |id| group.peer_silent(id),
            ) else {
                continue;
            };
            eprintln!("[raft region {region_id}] node {}: changing replicas — {change:?}", self.node_id);
            let _ = group.propose_conf_change(change).await;
        }
    }
}
