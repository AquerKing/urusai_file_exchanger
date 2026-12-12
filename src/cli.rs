use clap::{ArgAction, Parser, ValueEnum};
use rand::Rng;
use std::collections::HashSet;
use std::io::{self, BufRead, Write};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

const DEFAULT_PORT: u16 = 8090;
const TRANSFER_CODE_CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum Mode {
    #[value(alias = "instant")]
    Default,
    Continuous,
}

#[derive(Debug, Parser)]
#[command(name = "ufx", version, about = "Terminal file exchange client")]
struct Args {
    #[arg(short, long, value_enum, default_value = "default")]
    mode: Mode,

    #[arg(short, long, value_parser = parse_target)]
    target: Option<SocketAddrV4>,

    #[arg(long, num_args = 1.., value_name = "FILE_OR_FOLDER", action = ArgAction::Append)]
    files: Vec<PathBuf>,

    #[arg(short = 'n', long = "name", value_parser = validate_code)]
    name: Option<String>,
}

pub fn run() -> Result<(), String> {
    let args = Args::parse();
    let code = args.name.unwrap_or_else(generate_code);
    let queue = TransferQueue::new(args.files);
    match args.mode {
        Mode::Default => run_default(args.target, code, queue),
        Mode::Continuous => run_continuous(args.target, code, queue),
    }
}

fn run_default(
    target: Option<SocketAddrV4>,
    code: String,
    queue: TransferQueue,
) -> Result<(), String> {
    let Some(target) = target else {
        return Err("Instant mode requires a receiver IPv4 address via --target".into());
    };
    if queue.is_empty() {
        return Err("Instant mode requires at least one file or folder via --files".into());
    }
    println!("Transfer code: {code}");
    println!("Target: {target}");
    println!(
        "Queued {} path(s); waiting for the network transport layer.",
        queue.len()
    );
    Err("Network transport is not implemented; no connection or files were sent".into())
}

fn run_continuous(
    target: Option<SocketAddrV4>,
    code: String,
    mut queue: TransferQueue,
) -> Result<(), String> {
    let mut state = SessionState::default();
    if let Some(target) = target {
        for attempt in 1..=5 {
            println!("Connection attempt {attempt}/5: {target}");
            if attempt < 5 {
                std::thread::sleep(Duration::from_millis(200));
            }
        }
        println!(
            "Connection unavailable: network transport is not implemented; retry with connect later.\n"
        );
    }
    let stdin = io::stdin();
    loop {
        print!("{code}> ");
        io::stdout()
            .flush()
            .map_err(|e| format!("Failed to flush prompt: {e}"))?;
        let mut line = String::new();
        if stdin
            .lock()
            .read_line(&mut line)
            .map_err(|e| format!("Failed to read command: {e}"))?
            == 0
        {
            return Ok(());
        }
        let Some(words) = shlex::split(line.trim()) else {
            println!("Unmatched quote in command");
            continue;
        };
        if words.is_empty() {
            continue;
        }
        match words[0].as_str() {
            "connect" if words.len() == 2 => match parse_target(&words[1]) {
                Ok(target) => {
                    for attempt in 1..=5 {
                        println!("Connection attempt {attempt}/5: {target}");
                        if attempt < 5 {
                            std::thread::sleep(Duration::from_millis(200));
                        }
                    }
                    state.connected = false;
                    println!("Connection failed: network transport is not implemented");
                }
                Err(error) => println!("{error}"),
            },
            "track" if words.len() >= 2 => {
                let added = queue.track(words[1..].iter().map(PathBuf::from));
                println!(
                    "Added {added} path(s); queue contains {} path(s).",
                    queue.len()
                );
            }
            "untrack" if words.len() >= 2 => {
                let removed = queue.untrack(words[1..].iter().map(PathBuf::from));
                println!(
                    "Removed {removed} path(s); queue contains {} path(s).",
                    queue.len()
                );
            }
            "transfer" if words.len() == 1 => {
                if !state.connected {
                    println!("Not connected. Run 'connect IP[:Port]' first. Queue is unchanged.");
                } else if queue.is_empty() {
                    println!("Transfer queue is empty");
                } else {
                    let batch = queue.take_all();
                    println!(
                        "Collected {} path(s); waiting for the network transport layer, which is not implemented yet.",
                        batch.len()
                    );
                    queue.restore(batch);
                }
            }
            "status" if words.len() == 1 => {
                let transfer_state = if state.transferring {
                    "Transferring"
                } else {
                    "Ready"
                };
                let connection_state = if state.connected {
                    "Connected"
                } else {
                    "Not connected"
                };
                println!("Transfer code: {code}");
                println!("Status: {transfer_state} / {connection_state}");
                println!("Queued paths: {}", queue.len());
            }
            "exit" if words.len() == 1 => return Ok(()),
            "connect" | "track" | "untrack" | "transfer" | "status" | "exit" => println!(
                "Invalid command arguments. Usage: connect IP[:Port], track PATH..., transfer, status, untrack PATH..., exit"
            ),
            _ => println!(
                "Unknown command. Commands: connect, track, transfer, status, untrack, exit"
            ),
        }
    }
}

#[derive(Default)]
struct SessionState {
    connected: bool,
    transferring: bool,
}

struct TransferQueue {
    paths: Vec<PathBuf>,
    keys: HashSet<PathBuf>,
}

impl TransferQueue {
    fn new(paths: Vec<PathBuf>) -> Self {
        let mut queue = Self {
            paths: Vec::new(),
            keys: HashSet::new(),
        };
        queue.track(paths);
        queue
    }
    fn track(&mut self, paths: impl IntoIterator<Item = PathBuf>) -> usize {
        let mut added = 0;
        for path in paths {
            if self.keys.insert(path.clone()) {
                self.paths.push(path);
                added += 1;
            }
        }
        added
    }
    fn untrack(&mut self, paths: impl IntoIterator<Item = PathBuf>) -> usize {
        let mut removed = 0;
        for path in paths {
            if self.keys.remove(&path) {
                self.paths.retain(|queued| queued != &path);
                removed += 1;
            }
        }
        removed
    }
    fn take_all(&mut self) -> Vec<PathBuf> {
        self.keys.clear();
        std::mem::take(&mut self.paths)
    }
    fn restore(&mut self, paths: Vec<PathBuf>) {
        self.track(paths);
    }
    fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }
    fn len(&self) -> usize {
        self.paths.len()
    }
}

fn generate_code() -> String {
    let mut rng = rand::thread_rng();
    (0..6)
        .map(|_| TRANSFER_CODE_CHARS[rng.gen_range(0..TRANSFER_CODE_CHARS.len())] as char)
        .collect()
}

fn validate_code(value: &str) -> Result<String, String> {
    if !value.is_empty() && value.bytes().all(|b| b.is_ascii_alphanumeric()) {
        Ok(value.to_owned())
    } else {
        Err("Transfer code must be non-empty and contain only ASCII letters and digits".into())
    }
}

fn parse_target(value: &str) -> Result<SocketAddrV4, String> {
    let (ip_part, port_part) = match value.rsplit_once(':') {
        Some((ip, port)) => (ip, Some(port)),
        None => (value, None),
    };
    let ip = Ipv4Addr::from_str(ip_part)
        .map_err(|_| "Target must be an IPv4 address, optionally followed by :port".to_string())?;
    let port = match port_part {
        Some(port) => port
            .parse::<u16>()
            .map_err(|_| "Port must be a number from 1 to 65535".to_string())?,
        None => DEFAULT_PORT,
    };
    if port == 0 {
        return Err("Port must be a number from 1 to 65535".into());
    }
    Ok(SocketAddrV4::new(ip, port))
}
