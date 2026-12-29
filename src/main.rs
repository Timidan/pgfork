//! pgfork moves running reports off a live Postgres and makes instant branches of it, on Virtax microVMs.
//!
//! `pgfork serve` is the daemon. Every other command sends it one line of JSON and prints the answer.

mod branch;
mod cleanup;
mod daemon;
mod guard;
mod merge;
mod moving;
mod proxy;
mod vm;
mod wire;

use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// The daemon's socket [default: ~/.pgfork/pgfork.sock]
    #[arg(long, global = true)]
    socket: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the daemon where it can reach branch PostgreSQL ports directly
    Serve {
        /// The address branch ports listen on
        #[arg(long, default_value = "127.0.0.1")]
        listen: IpAddr,
        /// Require TLS 1.3 for client logins on all branches, using this PEM certificate chain
        #[arg(long, value_name = "PEM", requires = "tls_key")]
        tls_cert: Option<PathBuf>,
        /// PEM private key for the listener. The private connection to Postgres stays plaintext
        #[arg(long, value_name = "PEM", requires = "tls_cert")]
        tls_key: Option<PathBuf>,
        /// Create from a trusted, pinned, never-booted postgres image disk instead of pulling its tag. Repeat once per major
        #[arg(long, value_name = "ID")]
        image_disk: Vec<String>,
    },
    #[command(flatten)]
    Ask(Request),
}

/// What the daemon is asked: parsed from the command line, and sent as it is.
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Request {
    /// Create a database and print its URL, including the generated password
    Create {
        name: String,
        /// PostgreSQL major version from the official image
        #[arg(long, default_value_t = 19, value_parser = clap::value_parser!(u8).range(16..=19))]
        #[serde(default = "default_version")]
        postgres: u8,
        /// Place the database on this Virtax worker
        #[arg(long, value_name = "NAME")]
        worker: Option<String>,
        #[arg(long, default_value_t = 2)]
        cpus: u32,
        #[arg(long, default_value = "1G", value_parser = memory)]
        memory: u64,
        #[arg(long, default_value = "10G", value_parser = size)]
        disk: u64,
        /// Seconds without traffic before it goes to sleep; 0 means never
        #[arg(long, default_value_t = 300)]
        idle: u64,
        /// Read the postgres password from this file and omit it from the printed URL
        #[arg(long = "password-file", value_name = "FILE", value_parser = password)]
        password: Option<String>,
    },
    /// Fork a branch into independent copies that inherit its database roles and passwords
    Fork {
        parent: String,
        #[arg(required = true)]
        names: Vec<String>,
        /// Go back in its history: start from the newest copy of its disk that is at least this old, such as 90s or 2m
        #[arg(long, value_parser = age)]
        at: Option<u64>,
        /// Seconds without traffic before a fork goes to sleep [default: the parent's]
        #[arg(long)]
        idle: Option<u64>,
    },
    /// List the branches
    List {
        #[arg(long)]
        json: bool,
    },
    /// Take running reports off a branch: each goes on in a copy of its VM, and its client stays connected
    Move {
        name: String,
        /// The process IDs that Postgres gives the sessions [default: every session that can move]
        pids: Vec<i32>,
        /// Without process IDs: leave alone what has run for less than this many seconds
        #[arg(long, value_name = "SECONDS", default_value_t = 5)]
        older_than: u64,
    },
    /// Run a table change, moving conflicting reports out of the lock queue
    Migrate {
        name: String,
        /// One ALTER TABLE statement in the postgres database
        ddl: String,
        #[arg(long, default_value = "50ms", value_parser = duration_ms)]
        lock_timeout: u64,
        #[arg(long, default_value = "60s", value_parser = duration_ms)]
        timeout: u64,
    },
    /// Rehearse this branch's recorded table changes, then apply them to its parent without copying rows
    Merge { name: String },
    /// Watch for lock waits and reports holding back vacuum until interrupted
    Watch {
        name: String,
        #[arg(long, default_value = "1s", value_parser = duration_ms)]
        lock_wait: u64,
        #[arg(long, default_value_t = 10000, value_parser = clap::value_parser!(u64).range(1..))]
        dead_tuples: u64,
        #[arg(long, default_value = "30s", value_parser = duration_ms)]
        xmin_age: u64,
    },
    /// Keep the latest 60 disk copies for `fork --at`, using cluster storage
    History {
        name: String,
        /// Interval while the branch is active, such as 1m. Use "off" to stop and delete its history
        #[arg(value_name = "TIME|off", value_parser = every)]
        every: u64,
    },
    /// Put a branch to sleep now; its sessions stay connected
    Sleep { name: String },
    /// Wake a sleeping branch
    Wake { name: String },
    /// Delete each named branch with its VM, disk, network and history. Other forks keep their data
    Delete {
        #[arg(required = true)]
        names: Vec<String>,
    },
}

#[derive(Serialize, Deserialize)]
pub struct Reply {
    pub ok: bool,
    pub text: String,
}

fn number(text: &str, units: &[(char, u64)]) -> Option<u64> {
    let unit = text.chars().last()?;
    let (_, each) = units.iter().find(|(letter, _)| letter.eq_ignore_ascii_case(&unit))?;
    text[..text.len() - 1].parse::<u64>().ok()?.checked_mul(*each)
}

fn size(text: &str) -> Result<u64, String> {
    number(text, &[('M', 1 << 20), ('G', 1 << 30)]).ok_or_else(|| format!("{text:?} is not a size such as 512M or 8G"))
}

fn memory(text: &str) -> Result<u64, String> {
    size(text).and_then(|size| if size < 256 << 20 { Err("a database needs 256M or more".into()) } else { Ok(size) })
}

fn age(text: &str) -> Result<u64, String> {
    number(text, &[('s', 1), ('m', 60), ('h', 3600)]).ok_or_else(|| format!("{text:?} is not a time such as 90s or 2m"))
}

fn default_version() -> u8 {
    19
}

fn duration_ms(text: &str) -> Result<u64, String> {
    let ms = match text.strip_suffix("ms") {
        Some(n) => n.parse().ok(),
        None => age(text).ok().and_then(|secs| secs.checked_mul(1000)),
    };
    ms.filter(|n| (1..=i32::MAX as u64).contains(n))
        .ok_or_else(|| format!("expected a positive time such as 50ms or 1s, got {text:?}"))
}

fn every(text: &str) -> Result<u64, String> {
    match text {
        "off" => Ok(0),
        _ => age(text).and_then(|secs| if secs < 10 { Err("the shortest time is 10s".into()) } else { Ok(secs) }),
    }
}

fn password(file: &str) -> Result<String, String> {
    let text = std::fs::read_to_string(file).map_err(|error| format!("reading {file}: {error}"))?;
    let password = text.trim_end_matches(['\n', '\r']);
    if password.is_empty() {
        return Err(format!("{file} holds no password"));
    }
    Ok(password.to_owned())
}

async fn ask(socket: &Path, request: &Request) -> Result<Reply> {
    let mut stream = UnixStream::connect(socket)
        .await
        .with_context(|| format!("no pgfork daemon answers on {}; start one with `pgfork serve`", socket.display()))?;
    let mut line = serde_json::to_vec(request)?;
    line.push(b'\n');
    stream.write_all(&line).await?;
    let mut reply = String::new();
    stream.read_to_string(&mut reply).await?;
    serde_json::from_str(&reply).context("the daemon closed the connection without an answer; see its log")
}

async fn run(cli: Cli) -> Result<Reply> {
    let socket = match cli.socket {
        Some(socket) => socket,
        None => PathBuf::from(std::env::var_os("HOME").context("HOME is not set; give --socket")?)
            .join(".pgfork/pgfork.sock"),
    };
    match cli.command {
        Command::Serve { listen, tls_cert, tls_key, image_disk } => {
            let tls = tls_cert.zip(tls_key).map(|(cert, key)| proxy::tls(&cert, &key)).transpose()?;
            Ok(Reply { ok: true, text: daemon::serve(listen, &socket, tls, image_disk).await? })
        }
        Command::Ask(request @ Request::Watch { .. }) => loop {
            let reply = ask(&socket, &request).await?;
            if !reply.ok {
                return Ok(reply);
            }
            if !reply.text.is_empty() {
                println!("{}", reply.text);
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        },
        Command::Ask(request) => ask(&socket, &request).await,
    }
}

fn main() -> ExitCode {
    // By itself glibc would raise this limit, and then keep up to 64 MB for each thread that has freed a large buffer.
    // SAFETY: it only changes a setting of the allocator.
    #[cfg(target_env = "gnu")]
    unsafe {
        libc::mallopt(libc::M_MMAP_THRESHOLD, 128 << 10)
    };
    // Only the daemon serves concurrent clients. A CLI request needs one socket.
    let cli = Cli::parse();
    let mut runtime = if matches!(cli.command, Command::Serve { .. }) {
        tokio::runtime::Builder::new_multi_thread()
    } else {
        tokio::runtime::Builder::new_current_thread()
    };
    let runtime = runtime.enable_all().build().expect("building the async runtime");
    match runtime.block_on(run(cli)) {
        Ok(Reply { ok: true, text }) => {
            println!("{text}");
            ExitCode::SUCCESS
        }
        Ok(Reply { ok: false, text }) => {
            eprintln!("{text}");
            ExitCode::FAILURE
        }
        Err(error) => {
            eprintln!("pgfork: {error:#}");
            ExitCode::FAILURE
        }
    }
}
