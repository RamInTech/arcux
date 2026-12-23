//! arcux-server: opens the storage engine and serves the gRPC API.
//!
//! Usage:
//!   arcux-server --pd <addr:port>[,<addr:port>...] [--data <dir>] [--listen <addr:port>]
//!                [--node-id <n>] [--address <uri>] [--verbose]
//!
//! PD is required. It holds the catalog and tells this node which regions to host and where its
//! peers are, so a node is configured only with its own identity and PD's address.
//!
//! Defaults: --data ./arcux-data, --listen 127.0.0.1:50051, --node-id 1.

use std::net::SocketAddr;

use arcux_engine::Options;

const HELP: &str = "\
arcux-server --pd <addr:port> [--data <dir>] [--listen <addr:port>]
             [--node-id <n>] [--address <uri>] [--verbose]

      --pd        <addr:port>  the Placement Driver to join (required); a comma-separated list
                               for a replicated PD — the node follows its leader either way
  -d, --data      <dir>        data directory (default ./arcux-data)
  -l, --listen    <addr:port>  bind address (default 127.0.0.1:50051)
  -n, --node-id   <n>          this node's id (default 1)
      --address   <uri>        endpoint other nodes and clients reach this node at
                                (default: the bound --listen address)
  -v, --verbose                log every read and write (slow: each request waits for the log)

a single node:
  arcux-pd                                     # terminal 1
  arcux-server --pd 127.0.0.1:2379             # terminal 2
  arcux                                        # terminal 3 (the shell)

a 3-node cluster (PD assigns the regions and tells each node about the others):
  arcux-pd
  arcux-server -n 1 --pd 127.0.0.1:2379 --listen 127.0.0.1:50061
  arcux-server -n 2 --pd 127.0.0.1:2379 --listen 127.0.0.1:50062
  arcux-server -n 3 --pd 127.0.0.1:2379 --listen 127.0.0.1:50063

tables are declared from the client, not here:
  arcux> create table ledger cp
  arcux> create table events ap";

/// Add `http://` to a bare `addr:port`; an explicit scheme is kept.
fn as_uri(s: &str) -> String {
    if s.contains("://") {
        s.to_string()
    } else {
        format!("http://{s}")
    }
}

/// Prints a failure as plain text. Returning the error from `main` would print its `Debug` form.
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("arcux-server: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut data_dir: Option<String> = None;
    let mut listen: Option<String> = None;
    let mut pd: Option<String> = None;
    let mut node_id: u64 = 1;
    let mut address: Option<String> = None;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--data" | "-d" => data_dir = Some(args.next().ok_or("--data requires a directory")?),
            "--listen" | "-l" => listen = Some(args.next().ok_or("--listen requires an addr:port")?),
            "--pd" => pd = Some(args.next().ok_or("--pd requires a PD addr:port")?),
            "--node-id" | "-n" => {
                node_id = args
                    .next()
                    .ok_or("--node-id requires a number")?
                    .parse()
                    .map_err(|_| "--node-id must be a u64")?;
            }
            "--address" => address = Some(as_uri(&args.next().ok_or("--address requires a uri")?)),
            "--verbose" | "-v" => arcux_server::log_requests(),
            "--help" | "-h" => {
                println!("{HELP}");
                return Ok(());
            }
            other => return Err(format!("unknown argument: {other}").into()),
        }
    }

    let listen = listen.unwrap_or_else(|| "127.0.0.1:50051".to_string());
    let addr: SocketAddr = listen.parse()?;
    let opts = Options::new(data_dir.unwrap_or_else(|| "./arcux-data".to_string()));

    // Without PD a node cannot learn its regions, and nodes could give one table different ids.
    let Some(pd_endpoint) = pd else {
        return Err("--pd is required: PD holds the catalog and assigns this node its regions. \
                    Start one with `arcux-pd`, then pass --pd <addr:port>"
            .into());
    };

    arcux_server::serve_catalog(opts, addr, node_id, pd_endpoint, address).await
}
