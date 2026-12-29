//! arcux-pd: the Placement Driver server (timestamps, catalog and region router).
//!
//! One node (the default, a replicated group of one):
//!   arcux-pd [--data <dir>] [--listen <addr:port>]
//!
//! Three-node group on localhost, one command per terminal, where node i listens on 2379+i-1:
//!   arcux-pd -n 1 --cluster 3
//!   arcux-pd -n 2 --cluster 3
//!   arcux-pd -n 3 --cluster 3
//!
//! Three-node group on real hosts:
//!   arcux-pd -n 1 --listen 10.0.0.1:2379 --peer 2=10.0.0.2:2379 --peer 3=10.0.0.3:2379

use std::collections::HashMap;
use std::net::SocketAddr;

/// Base port for `--cluster`: node `i` listens on `PD_BASE_PORT + i - 1`.
const PD_BASE_PORT: u16 = 2379;

/// Prints errors with `Display`. Returning them from `main` would print their `Debug` form.
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("arcux-pd: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut data_dir: Option<String> = None;
    let mut listen: Option<String> = None;
    let mut node_id: Option<u64> = None;
    let mut cluster: Option<u64> = None;
    let mut peers: Vec<(u64, String)> = Vec::new();
    let mut replicas = arcux_pd::replicated::DEFAULT_REPLICAS;
    let mut detector = arcux_pd::raft_server::FailureDetector::default();

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--data" | "-d" => data_dir = Some(args.next().ok_or("--data requires a directory")?),
            "--listen" | "-l" => listen = Some(args.next().ok_or("--listen requires an addr:port")?),
            "--node-id" | "-n" => {
                node_id = Some(args.next().ok_or("--node-id requires an id")?.parse()?)
            }
            "--cluster" | "-c" => {
                cluster = Some(args.next().ok_or("--cluster requires a node count")?.parse()?)
            }
            "--peer" => {
                let spec = args.next().ok_or("--peer requires id=address")?;
                let (id, addr) = spec.split_once('=').ok_or("--peer must be id=address")?;
                peers.push((id.parse()?, as_uri(addr)));
            }
            "--replicas" | "-r" => {
                replicas = args.next().ok_or("--replicas requires a count")?.parse()?;
                if replicas == 0 {
                    return Err("--replicas must be at least 1".into());
                }
            }
            "--replace-after" => {
                let secs = args.next().ok_or("--replace-after requires a number of seconds")?.parse()?;
                detector.lost_after = std::time::Duration::from_secs(secs);
                if detector.lost_after < detector.down_after {
                    return Err(format!("--replace-after must be at least {:?}", detector.down_after).into());
                }
            }
            "--help" | "-h" => {
                println!("{HELP}");
                return Ok(());
            }
            other => return Err(format!("unknown argument: {other}").into()),
        }
    }

    // A bare TSO and router for tests that want a PD with no log. It has no region table, so
    // `create_table` is refused.
    let id = node_id.unwrap_or(1);
    let (addrs, bind) = topology(id, cluster, listen, peers)?;
    // Per-node by default, so replicas on one host do not share a log.
    let data_dir = data_dir.unwrap_or_else(|| format!("./arcux-pd-n{id}"));
    arcux_pd::format::check_or_init(&data_dir, "PD data")?;
    // A PD replica's Raft log and votes belong to its id, just as a data node's do.
    arcux_pd::format::claim_identity(&data_dir, "pd", id)?;
    arcux_pd::raft_server::serve(id, addrs, bind, &data_dir, replicas, detector).await
}

/// Build the `id -> PD address` topology and this node's bind address, from `--cluster N`
/// (localhost) or from `--peer`s plus `--listen`.
fn topology(
    id: u64,
    cluster: Option<u64>,
    listen: Option<String>,
    peers: Vec<(u64, String)>,
) -> Result<(HashMap<u64, String>, SocketAddr), Box<dyn std::error::Error + Send + Sync>> {
    let mut addrs: HashMap<u64, String> = HashMap::new();
    let bind: SocketAddr;

    if let Some(n) = cluster {
        if id < 1 || id > n {
            return Err(format!("--node-id {id} must be in 1..={n}").into());
        }
        for i in 1..=n {
            let port = PD_BASE_PORT + (i as u16) - 1;
            addrs.insert(i, format!("http://127.0.0.1:{port}"));
        }
        let port = PD_BASE_PORT + (id as u16) - 1;
        bind = format!("127.0.0.1:{port}").parse()?;
    } else {
        // A group of one can default its address. With peers, `--listen` is required because it is
        // the address they dial, and localhost would be a wrong guess.
        let listen = match listen {
            Some(l) => l,
            None if peers.is_empty() => format!("127.0.0.1:{PD_BASE_PORT}"),
            None => return Err("--peer needs this node's own --listen, for peers to reach it".into()),
        };
        bind = listen.parse()?;
        addrs.insert(id, as_uri(&listen));
        for (pid, addr) in peers {
            addrs.insert(pid, addr);
        }
    }
    Ok((addrs, bind))
}

/// Prepend `http://` to a bare `host:port`; tonic's `Channel` needs a scheme.
fn as_uri(addr: &str) -> String {
    if addr.starts_with("http://") || addr.starts_with("https://") {
        addr.to_string()
    } else {
        format!("http://{addr}")
    }
}

const HELP: &str = "\
arcux-pd — Placement Driver (TSO, catalog, region router)

One node (the default — owns the catalog, so `create table` works):
  arcux-pd [--data <dir>] [--listen <addr:port>]

Replicated 3-node group (PD-on-Raft), one command per terminal:
  arcux-pd -n <id> --cluster <N>                 # localhost ids 1..=N, base port 2379
  arcux-pd -n <id> --listen <addr> --peer <id>=<addr> ...   # explicit topology

Flags:
  -d, --data <dir>        data directory for the Raft log.
                          Default ./arcux-pd-n<id>
  -l, --listen <addr>     serving address (host:port); default 127.0.0.1:2379
  -n, --node-id <id>      this node's id (default 1)
  -c, --cluster <N>       derive a localhost N-node topology
      --peer <id>=<addr>  a peer's id and address (repeatable, explicit mode)
  -r, --replicas <N>      voters to grow each data region to (default 3). The first node to
                          join founds a region alone; each later one is added by membership
                          change until N are voters
      --replace-after <s> seconds a node may be silent before its replicas are rebuilt on a
                          spare node (default 300). Needs more than --replicas nodes
  -h, --help              show this help";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_flags_is_a_group_of_one_on_the_default_port() {
        let (addrs, bind) = topology(1, None, None, Vec::new()).expect("no flags must work");
        assert_eq!(bind, format!("127.0.0.1:{PD_BASE_PORT}").parse().unwrap());
        assert_eq!(addrs.len(), 1, "a group of one");
        assert_eq!(addrs[&1], format!("http://127.0.0.1:{PD_BASE_PORT}"));
    }

    #[test]
    fn cluster_derives_a_localhost_topology() {
        let (addrs, bind) = topology(2, Some(3), None, Vec::new()).unwrap();
        assert_eq!(bind, format!("127.0.0.1:{}", PD_BASE_PORT + 1).parse().unwrap());
        assert_eq!(addrs.len(), 3);
        assert_eq!(addrs[&3], format!("http://127.0.0.1:{}", PD_BASE_PORT + 2));
    }

    #[test]
    fn an_explicit_peer_needs_this_node_s_own_listen() {
        let peers = vec![(2, "http://10.0.0.2:2379".to_string())];
        assert!(topology(1, None, None, peers.clone()).is_err(), "cannot guess our own address");

        let (addrs, bind) = topology(1, None, Some("10.0.0.1:2379".into()), peers).unwrap();
        assert_eq!(bind, "10.0.0.1:2379".parse().unwrap());
        assert_eq!(addrs[&1], "http://10.0.0.1:2379");
        assert_eq!(addrs[&2], "http://10.0.0.2:2379");
    }
}
