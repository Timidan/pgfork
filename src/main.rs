//! pgfork: instant branches of a running Postgres, on Virtax microVMs.
//!
//! `pgfork serve` is the daemon. Every other command sends it one line of JSON and prints the answer.

mod branch;
mod cleanup;
mod daemon;
mod proxy;
mod vm;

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
    /// Run the daemon, on the Virtax server
    Serve {
        /// The address branch ports listen on. The stock image has no TLS, so reach it through an SSH tunnel
        #[arg(long, default_value = "127.0.0.1")]
        listen: IpAddr,
    },
    #[command(flatten)]
    Ask(Request),
}

/// What the daemon is asked: parsed from the command line, and sent as it is.
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Request {
    /// Create a database
    Create {
        name: String,
        #[arg(long, default_value_t = 2)]
        cpus: u32,
        #[arg(long, default_value = "1G", value_parser = memory)]
        memory: u64,
        #[arg(long, default_value = "10G", value_parser = size)]
        disk: u64,
        /// Seconds without traffic before it goes to sleep; 0 means never
        #[arg(long, default_value_t = 300)]
        idle: u64,
        /// Read the postgres user's password from this file in place of a random one
        #[arg(long = "password-file", value_name = "FILE", value_parser = password)]
        password: Option<String>,
    },
    /// Fork a branch, with its memory, into one or more new branches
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
    /// Copy a branch's disk every so often, so that `fork --at` can go back
    History {
        name: String,
        /// The time between two copies while clients use it, such as 1m; "off" stops them and deletes those there are
        #[arg(value_name = "TIME|off", value_parser = every)]
        every: u64,
    },
    /// Put a branch to sleep now; its sessions stay connected
    Sleep { name: String },
    /// Wake a sleeping branch
    Wake { name: String },
    /// Delete branches, each with its VM, disk, network and history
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
        Command::Serve { listen } => Ok(Reply { ok: true, text: daemon::serve(listen, &socket).await? }),
        Command::Ask(request) => ask(&socket, &request).await,
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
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
