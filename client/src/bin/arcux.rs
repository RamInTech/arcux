//! `arcux`: an interactive shell for a running `arcux-server`.
//!
//!   cargo run -p arcux-client --bin arcux
//!   cargo install --path client && arcux     # or install it
//!
//! Connects to `$ARCUX_ADDR` (default `http://127.0.0.1:50051`). `$ARCUX_PD` routes each key
//! through PD. `$ARCUX_CLUSTER`, or a comma-separated `$ARCUX_ADDR`, follows the leader across
//! nodes and takes precedence over PD.

use std::io::{self, Write};
use std::time::Duration;

use arcux_client::{Client, ClientError};
use arcux_rpc::kv::Regime;

const BANNER: &str = r"
   █████╗ ██████╗  ██████╗██╗   ██╗██╗  ██╗
  ██╔══██╗██╔══██╗██╔════╝██║   ██║╚██╗██╔╝
  ███████║██████╔╝██║     ██║   ██║ ╚███╔╝
  ██╔══██║██╔══██╗██║     ██║   ██║ ██╔██╗
  ██║  ██║██║  ██║╚██████╗╚██████╔╝██╔╝ ██╗
  ╚═╝  ╚═╝╚═╝  ╚═╝ ╚═════╝ ╚═════╝ ╚═╝  ╚═╝";

const CYAN: &str = "\x1b[36m";
const DIM: &str = "\x1b[2m";
const BOLD: &str = "\x1b[1m";
const RESET: &str = "\x1b[0m";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pd = std::env::var("ARCUX_PD").ok();
    let endpoints = resolve_endpoints();

    let (mut client, mode) = if endpoints.len() > 1 {
        (Client::connect_cluster(endpoints.clone())?, format!("cluster of {} nodes, following the leader", endpoints.len()))
    } else if let Some(pd_uri) = &pd {
        (Client::connect_with_pd(endpoints[0].clone(), pd_uri.clone())?, format!("region-aware via PD {pd_uri}"))
    } else {
        (Client::connect(endpoints[0].clone())?, "direct".to_string())
    };

    print_banner(&endpoints, &mode);

    // Remember the current node so a switch can be announced. Don't call it a "leader": for an AP
    // key it is just a coordinator, and the client can't tell which kind a key is.
    let mut last_node = client.current_endpoint();
    if let Some(l) = &last_node {
        println!("  {DIM}routing via {l}{RESET}\n");
    }

    // The table chosen with `use`, for commands that omit `<table>`.
    let mut current_table: Option<String> = None;

    let stdin = io::stdin();
    let mut line = String::new();
    loop {
        print!("{CYAN}arcux>{RESET} ");
        io::stdout().flush().ok();

        line.clear();
        // 0 bytes read is EOF (Ctrl-D).
        if stdin.read_line(&mut line)? == 0 {
            println!();
            break;
        }

        let args = tokenize(&line);
        let Some(cmd) = args.first().map(String::as_str) else {
            continue;
        };

        match cmd {
            "quit" | "exit" | "q" => break,
            "help" | "h" | "?" => print_help(),
            "leader" => match client.current_endpoint() {
                Some(l) => println!("{DIM}current leader (assumed): {l}{RESET}"),
                None => println!("{DIM}not in cluster mode (single node / PD){RESET}"),
            },
            "connect" => match args.get(1) {
                Some(uri) => match Client::connect(uri.clone()) {
                    Ok(c) => {
                        client = c;
                        last_node = None;
                        println!("{DIM}connected to {uri}{RESET}");
                    }
                    Err(e) => eprintln!("error: {e}"),
                },
                None => eprintln!("usage: connect <uri>"),
            },
            "use" => match args.get(1).map(String::as_str) {
                Some("none" | "-") => {
                    current_table = None;
                    println!("{DIM}cleared — put/get/delete now use the 'default' table (CP) unless given <table> inline{RESET}");
                }
                Some(t) => {
                    current_table = Some(t.to_string());
                    println!("{DIM}using table {t:?} — put/get/delete no longer need <table>{RESET}");
                }
                None => match &current_table {
                    Some(t) => println!("{DIM}current table: {t:?}{RESET}"),
                    None => println!(
                        "{DIM}no table selected — commands use 'default'; select another with 'use <table>'{RESET}"
                    ),
                },
            },
            _ => {
                // Announce a switch only on success. A failed command may just have cycled through
                // unreachable nodes.
                if run_command(&mut client, &args, &current_table).await {
                    announce_node_change(&client, &mut last_node);
                } else {
                    last_node = client.current_endpoint();
                }
            }
        }
    }

    println!("{DIM}bye{RESET}");
    Ok(())
}

/// Run one command and print any error. `NoLeader` usually means an election is in progress, so it
/// is retried for about 10s. Returns whether the command succeeded.
async fn run_command(client: &mut Client, args: &[String], table: &Option<String>) -> bool {
    let mut announced = false;
    for _ in 0..40 {
        match dispatch(client, args, table).await {
            Ok(()) => return true,
            Err(e) if is_no_leader(e.as_ref()) => {
                if !announced {
                    eprintln!("{DIM}· no leader right now — waiting for the cluster to elect one…{RESET}");
                    announced = true;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            // No node answered, so there is no election to wait for.
            Err(e) if is_unreachable(e.as_ref()) => {
                eprintln!("{DIM}error:{RESET} can't reach any arcux server — is the cluster running?");
                return false;
            }
            Err(e) => {
                eprintln!("{DIM}error:{RESET} {e}");
                return false;
            }
        }
    }
    eprintln!("{DIM}error:{RESET} still no leader after retrying — is a majority of the cluster up?");
    false
}

fn is_no_leader(e: &(dyn std::error::Error + 'static)) -> bool {
    matches!(e.downcast_ref::<ClientError>(), Some(ClientError::NoLeader))
}

fn is_unreachable(e: &(dyn std::error::Error + 'static)) -> bool {
    matches!(e.downcast_ref::<ClientError>(), Some(ClientError::Unreachable))
}

/// Say so if the client now routes to a different node.
fn announce_node_change(client: &Client, last: &mut Option<String>) {
    let now = client.current_endpoint();
    if now.is_some() && now != *last {
        if let Some(l) = &now {
            println!("{DIM}· now routing via {l}{RESET}");
        }
        *last = now;
    }
}

/// The node endpoints, from the first of these that is set:
/// - `ARCUX_CLUSTER=N`: localhost nodes `1..=N` on port `ARCUX_BASE_PORT + i` (base default 50060);
/// - `ARCUX_ADDR`, split on commas;
/// - `http://127.0.0.1:50051`.
fn resolve_endpoints() -> Vec<String> {
    if let Ok(n) = std::env::var("ARCUX_CLUSTER") {
        if let Ok(n) = n.parse::<u64>() {
            let base: u64 = std::env::var("ARCUX_BASE_PORT")
                .ok()
                .and_then(|p| p.parse().ok())
                .unwrap_or(50060);
            return (1..=n).map(|i| format!("http://127.0.0.1:{}", base + i)).collect();
        }
    }
    let addr = std::env::var("ARCUX_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    addr.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect()
}

/// Run one command. `table` is the `use` selection, for commands that omit `<table>`. Forms are
/// told apart by argument count, so `get` with a `read_ts` needs an explicit table, and a bounded
/// `scan` always uses the selected one.
async fn dispatch(
    client: &mut Client,
    args: &[String],
    table: &Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<&str> = args.iter().map(String::as_str).collect();
    match a.as_slice() {
        ["put", table, key, value] => {
            let ts = client.put(*table, key.as_bytes().to_vec(), value.as_bytes().to_vec()).await?;
            println!("OK  {DIM}commit_ts {ts}{RESET}");
        }
        ["put", key, value] => {
            let ts = client.put(default_table(table), key.as_bytes().to_vec(), value.as_bytes().to_vec()).await?;
            println!("OK  {DIM}commit_ts {ts}{RESET}");
        }
        ["get", table, key] => print_value(client.get(*table, key.as_bytes().to_vec()).await?),
        ["get", table, key, read_ts] => {
            let ts: u64 = read_ts.parse().map_err(|_| format!("read_ts must be a u64, got {read_ts:?}"))?;
            print_value(client.get_at(*table, key.as_bytes().to_vec(), ts).await?);
        }
        ["get", key] => print_value(client.get(default_table(table), key.as_bytes().to_vec()).await?),
        ["del" | "delete", table, key] => {
            let ts = client.delete(*table, key.as_bytes().to_vec()).await?;
            println!("OK  {DIM}commit_ts {ts}{RESET}");
        }
        ["del" | "delete", key] => {
            let ts = client.delete(default_table(table), key.as_bytes().to_vec()).await?;
            println!("OK  {DIM}commit_ts {ts}{RESET}");
        }
        ["scan"] => print_pairs(client.scan(default_table(table), vec![], vec![], 0).await?),
        ["scan", table_arg] => print_pairs(client.scan(table_arg.to_string(), vec![], vec![], 0).await?),
        ["scan", start, end] => {
            print_pairs(client.scan(default_table(table), start.as_bytes().to_vec(), end.as_bytes().to_vec(), 0).await?)
        }
        ["scan", start, end, limit] => {
            let limit: u32 = limit.parse().map_err(|_| format!("limit must be a u32, got {limit:?}"))?;
            print_pairs(
                client.scan(default_table(table), start.as_bytes().to_vec(), end.as_bytes().to_vec(), limit).await?,
            );
        }
        ["create", "table", name, regime] => {
            let regime = parse_regime(regime)?;
            let (table_id, region, _start, _end) =
                client.create_table(name.to_string(), regime).await?;
            println!("OK  {DIM}table {table_id} in region {region}{RESET}");
        }
        ["tables"] => print_tables(client.list_tables().await?),
        [other, ..] => return Err(format!("unknown command {other:?} — try 'help'").into()),
        [] => {}
    }
    Ok(())
}

fn parse_regime(s: &str) -> Result<Regime, String> {
    match s.to_ascii_lowercase().as_str() {
        "cp" => Ok(Regime::Cp),
        "ap" => Ok(Regime::Ap),
        other => Err(format!("regime must be cp or ap, got {other:?}")),
    }
}

/// The `use` selection, or the built-in `default` table.
fn default_table(table: &Option<String>) -> String {
    table.clone().unwrap_or_else(|| "default".to_string())
}

fn print_banner(endpoints: &[String], mode: &str) {
    println!("{CYAN}{BANNER}{RESET}");
    println!("  {DIM}a distributed transactional KV store{RESET}");
    if endpoints.len() == 1 {
        println!("  {BOLD}server{RESET} {}  {DIM}({mode}){RESET}", endpoints[0]);
    } else {
        println!("  {BOLD}servers{RESET} {}  {DIM}({mode}){RESET}", endpoints.join(", "));
    }
    println!("  {DIM}type 'help' for commands, 'quit' to exit{RESET}");
}

fn print_help() {
    println!(
        "\
commands:
  use <table>                        select a default table — then put/get/delete can drop <table>
  use                                show the currently selected table
  use none                           clear the selection (put/get/delete fall back to 'default')
  put [<table>] <key> <value>        write a value (autocommit); prints commit_ts
  get [<table>] <key> [read_ts]      read latest, or the MVCC snapshot at read_ts
  delete [<table>] <key>             delete a key (autocommit)
  scan <start> <end> [limit]         range scan [start, end) within a table (empty end = to the
                                      end of that table); table-scoped via 'use' or the default
  scan <table>                       full-table scan (every key in <table>)
  scan                               full-table scan of the 'use'-selected table, or of 'default'
  create table <name> <cp|ap>        create a table and host its region live, no restart
  tables                             list every table with its id and CP/AP regime
  connect <uri>                      point the shell at a different server
  leader                             show the node currently assumed to be the leader
  help | quit

notes:
  <table> is optional — omitted, it means the built-in 'default' table (always CP);
  select another with 'use <table>'
  'scan <word>' is always a full-table scan by name, even a mistyped single-word range scan
  values with spaces: put ledger greeting \"hello, arcux\"
  <table> selects CP-vs-AP placement, fixed when the table is created; keys are stored under
  the table's numeric id, and reads give them back to you without it
  cluster mode: set ARCUX_CLUSTER=3 (or a comma-separated ARCUX_ADDR) to auto-follow the leader"
    );
}

fn print_value(v: Option<Vec<u8>>) {
    match v {
        Some(bytes) => println!("{}", render(&bytes)),
        None => println!("{DIM}<none>{RESET}"),
    }
}

fn print_pairs(pairs: Vec<(Vec<u8>, Vec<u8>)>) {
    if pairs.is_empty() {
        println!("{DIM}<empty>{RESET}");
        return;
    }
    for (k, v) in &pairs {
        println!("  {} = {}", render(k), render(v));
    }
    println!("{DIM}{} row(s){RESET}", pairs.len());
}

fn print_tables(tables: Vec<(u32, String, Regime)>) {
    let width = tables.iter().map(|(_, n, _)| n.chars().count()).max().unwrap_or(4).max(4);
    println!("  {BOLD}{:>3}  {:<width$}  REGIME{RESET}", "ID", "NAME", width = width);
    for (id, name, regime) in &tables {
        let regime = if *regime == Regime::Ap { "AP" } else { "CP" };
        println!("  {id:>3}  {name:<width$}  {regime}", width = width);
    }
    println!(
        "{DIM}{} table(s); a command with no <table> uses 'default'{RESET}",
        tables.len()
    );
}

/// UTF-8 if valid, else a byte-array debug string.
fn render(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(s) => s.to_string(),
        Err(_) => format!("{bytes:?}"),
    }
}

/// Split on whitespace. Double quotes group a value with spaces: `put k "a b c"`.
fn tokenize(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_quote = false;
    let mut has_token = false;
    for ch in line.chars() {
        match ch {
            '"' => has_token = true, // marks a token even if empty; in_quote is toggled below
            c if c.is_whitespace() && !in_quote => {
                if has_token {
                    out.push(std::mem::take(&mut cur));
                    has_token = false;
                }
            }
            c => {
                cur.push(c);
                has_token = true;
            }
        }
        if ch == '"' {
            in_quote = !in_quote;
        }
    }
    if has_token {
        out.push(cur);
    }
    out
}
