//! A node's connection to PD, which follows PD's leader.
//!
//! Only the leader answers; a follower replies `unavailable` and may name the leader (see
//! `redirect` in `pd/src/raft_server.rs`). Attempts are bounded and every call has a timeout, so a
//! PD outage is an error rather than a hang.

use std::future::Future;
use std::sync::Mutex;
use std::time::Duration;

use arcux_rpc::pd::pd_service_client::PdServiceClient;
use tonic::transport::{Channel, Endpoint};
use tonic::{Response, Status};

/// `create_table` is the slowest: a Raft round plus a push to every node.
const PD_RPC_TIMEOUT: Duration = Duration::from_secs(5);
const PD_CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
/// A few of these span a PD election.
const PD_RETRY_PAUSE: Duration = Duration::from_millis(100);

pub struct PdLink {
    /// Those from `--pd`, plus any named by a redirect.
    endpoints: Mutex<Vec<String>>,
    /// Index into `endpoints` of the PD believed to lead.
    current: Mutex<usize>,
    connection: Mutex<Option<(String, PdServiceClient<Channel>)>>,
}

impl PdLink {
    /// Connects on the first call, so PD need not be up yet.
    pub fn new(endpoints: Vec<String>) -> Result<PdLink, Box<dyn std::error::Error + Send + Sync>> {
        let endpoints: Vec<String> = endpoints.into_iter().map(|e| as_uri(&e)).collect();
        if endpoints.is_empty() {
            return Err("--pd needs at least one address".into());
        }
        for e in &endpoints {
            Endpoint::from_shared(e.clone()).map_err(|err| format!("invalid PD address {e:?}: {err}"))?;
        }
        Ok(PdLink { endpoints: Mutex::new(endpoints), current: Mutex::new(0), connection: Mutex::new(None) })
    }

    pub fn parse(arg: &str) -> Result<PdLink, Box<dyn std::error::Error + Send + Sync>> {
        PdLink::new(arg.split(',').map(str::trim).filter(|s| !s.is_empty()).map(String::from).collect())
    }

    pub fn current_endpoint(&self) -> String {
        let eps = self.endpoints.lock().expect("pd endpoints poisoned");
        eps[*self.current.lock().expect("pd current poisoned") % eps.len()].clone()
    }

    fn client(&self) -> PdServiceClient<Channel> {
        let addr = self.current_endpoint();
        let mut connection = self.connection.lock().expect("pd connection poisoned");
        if let Some((_, client)) = connection.as_ref().filter(|(a, _)| *a == addr) {
            return client.clone();
        }
        let endpoint = Endpoint::from_shared(addr.clone())
            .expect("validated in PdLink::new")
            .connect_timeout(PD_CONNECT_TIMEOUT)
            .timeout(PD_RPC_TIMEOUT);
        let client = PdServiceClient::new(endpoint.connect_lazy());
        *connection = Some((addr, client.clone()));
        client
    }

    fn follow(&self, addr: &str) {
        let addr = as_uri(addr);
        let mut eps = self.endpoints.lock().expect("pd endpoints poisoned");
        let idx = match eps.iter().position(|e| *e == addr) {
            Some(i) => i,
            None => {
                eps.push(addr);
                eps.len() - 1
            }
        };
        *self.current.lock().expect("pd current poisoned") = idx;
    }

    fn rotate(&self) {
        let n = self.endpoints.lock().expect("pd endpoints poisoned").len();
        let mut cur = self.current.lock().expect("pd current poisoned");
        *cur = (*cur + 1) % n;
    }

    /// Follows redirects and skips unreachable addresses. Any other error is PD's answer.
    pub async fn call<T, F, Fut>(&self, mut call: F) -> Result<T, Status>
    where
        F: FnMut(PdServiceClient<Channel>) -> Fut,
        Fut: Future<Output = Result<Response<T>, Status>>,
    {
        // Twice around: once to find the leader, once more across an election.
        let attempts = 2 * self.endpoints.lock().expect("pd endpoints poisoned").len() + 1;
        let mut last = Status::unavailable("PD is unreachable");
        for _ in 0..attempts {
            match call(self.client()).await {
                Ok(resp) => return Ok(resp.into_inner()),
                Err(s) => {
                    match redirect(&s) {
                        Some(Some(leader)) => self.follow(&leader),
                        Some(None) => {
                            self.rotate();
                            tokio::time::sleep(PD_RETRY_PAUSE).await;
                        }
                        // A source error means PD never answered: try the next one.
                        None if std::error::Error::source(&s).is_some()
                            || s.code() == tonic::Code::DeadlineExceeded =>
                        {
                            self.rotate();
                            tokio::time::sleep(PD_RETRY_PAUSE).await;
                        }
                        None => return Err(s),
                    }
                    last = s;
                }
            }
        }
        Err(last)
    }
}

/// `Some(Some(addr))` names the leader, `Some(None)` means none is elected yet, and `None` is any
/// other status.
fn redirect(s: &Status) -> Option<Option<String>> {
    if s.code() != tonic::Code::Unavailable {
        return None;
    }
    let msg = s.message();
    if !msg.starts_with("not pd leader") {
        return None;
    }
    Some(msg.split_once("leader at ").map(|(_, addr)| addr.trim().to_string()))
}

fn as_uri(s: &str) -> String {
    if s.contains("://") {
        s.to_string()
    } else {
        format!("http://{s}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_redirect_naming_the_leader_is_followed() {
        let s = Status::unavailable("not pd leader; leader at http://127.0.0.1:2380");
        assert_eq!(redirect(&s), Some(Some("http://127.0.0.1:2380".to_string())));
        assert_eq!(redirect(&Status::unavailable("not pd leader; no leader elected yet")), Some(None));
        assert_eq!(redirect(&Status::unavailable("create_table: only 1 of 3 voters")), None);
        assert_eq!(redirect(&Status::already_exists("table exists")), None);
    }

    #[test]
    fn follow_points_at_the_named_leader_and_learns_new_addresses() {
        let link = PdLink::parse("127.0.0.1:2379, 127.0.0.1:2380").unwrap();
        assert_eq!(link.current_endpoint(), "http://127.0.0.1:2379");
        link.follow("http://127.0.0.1:2380");
        assert_eq!(link.current_endpoint(), "http://127.0.0.1:2380");
        link.follow("http://127.0.0.1:2381"); // a PD member not given with --pd
        assert_eq!(link.current_endpoint(), "http://127.0.0.1:2381");
        link.rotate();
        assert_eq!(link.current_endpoint(), "http://127.0.0.1:2379", "rotation wraps");
    }

    #[test]
    fn an_empty_or_malformed_pd_list_is_refused() {
        assert!(PdLink::parse("").is_err());
        assert!(PdLink::parse(" , ").is_err());
    }
}
