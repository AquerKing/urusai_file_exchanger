use clap::{ArgAction, Parser, ValueEnum};
use rand::Rng;
use std::{
    collections::HashSet,
    io::{self, BufRead, Write},
    net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
    path::PathBuf,
    str::FromStr,
    time::{Duration, Instant},
};

const PORT: u16 = 8090;
const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Mode {
    #[value(alias = "instant")]
    Default,
    Continuous,
}

#[derive(Parser)]
#[command(name = "ufx", version)]
struct Args {
    #[arg(short, long, value_enum, default_value = "default")]
    mode: Mode,
    #[arg(short,long,value_parser=parse_target)]
    target: Option<SocketAddrV4>,
    #[arg(long,num_args=1..,value_name="FILE_OR_FOLDER",action=ArgAction::Append)]
    files: Vec<PathBuf>,
    #[arg(short='n',long="name",value_parser=validate_code)]
    name: Option<String>,
    #[arg(long)]
    receive: bool,
}

pub fn run() -> Result<(), String> {
    let a = Args::parse();
    let code = a.name.unwrap_or_else(generate_code);
    if a.receive {
        if a.mode != Mode::Default {
            return Err("--receive is only available in default mode".into());
        }
        return receive(code);
    }
    match a.mode {
        Mode::Default => instant(
            a.target.ok_or("Default mode requires --target")?,
            code,
            a.files,
        ),
        Mode::Continuous => continuous(a.target, code, a.files),
    }
}

fn instant(addr: SocketAddrV4, code: String, paths: Vec<PathBuf>) -> Result<(), String> {
    if paths.is_empty() {
        return Err("--files is required".into());
    }
    let mut s = crate::client::connect(addr, &code)?;
    crate::client::send_batch(&mut s, &paths)?;
    crate::client::finish(&mut s)
}

fn continuous(
    target: Option<SocketAddrV4>,
    code: String,
    files: Vec<PathBuf>,
) -> Result<(), String> {
    let c = code.clone();
    let listener = crate::server::bind_listener()?;
    std::thread::spawn(move || {
        for incoming in listener.incoming() {
            match incoming {
                Ok(stream) => {
                    let code = c.clone();
                    std::thread::spawn(move || {
                        if let Err(e) = crate::client::serve_connection(stream, code) {
                            eprintln!("Peer: {e}");
                        }
                    });
                }
                Err(e) => eprintln!("Accept: {e}"),
            }
        }
    });
    let mut q = Queue::new(files);
    let mut stream = None;
    if let Some(addr) = target {
        for n in 1..=5 {
            match crate::client::connect(addr, &code) {
                Ok(s) => {
                    stream = Some(s);
                    println!("Connected to {addr}");
                    break;
                }
                Err(e) => {
                    println!("Attempt {n}/5: {e}");
                    std::thread::sleep(Duration::from_secs(1))
                }
            }
        }
    }
    let stdin = io::stdin();
    loop {
        print!("{code}> ");
        io::stdout().flush().map_err(|e| e.to_string())?;
        let mut line = String::new();
        if stdin
            .lock()
            .read_line(&mut line)
            .map_err(|e| e.to_string())?
            == 0
        {
            return Ok(());
        }
        let Some(w) = shlex::split(line.trim()) else {
            println!("Invalid quoting");
            continue;
        };
        if w.is_empty() {
            continue;
        }
        match w[0].as_str() {
            "connect" if w.len() == 2 => {
                match parse_target(&w[1]).and_then(|a| crate::client::connect(a, &code)) {
                    Ok(s) => {
                        stream = Some(s);
                        println!("Connected")
                    }
                    Err(e) => println!("Connect failed: {e}"),
                }
            }
            "track" if w.len() > 1 => println!(
                "Added {} path(s)",
                q.track(w[1..].iter().map(PathBuf::from))
            ),
            "untrack" if w.len() > 1 => println!(
                "Removed {} path(s)",
                q.untrack(w[1..].iter().map(PathBuf::from))
            ),
            "transfer" => {
                if let Some(s) = stream.as_mut() {
                    match crate::client::send_batch(s, &q.paths) {
                        Ok(()) => {
                            q.clear();
                            println!("Transfer complete")
                        }
                        Err(e) => {
                            println!("Transfer failed: {e}");
                            stream = None
                        }
                    }
                } else {
                    println!("Not connected")
                }
            }
            "status" => println!(
                "Code: {code}\nStatus: {}\nQueued: {}",
                if stream.is_some() {
                    "Ready"
                } else {
                    "Not connected"
                },
                q.paths.len()
            ),
            "exit" => {
                if let Some(mut s) = stream {
                    let _ = crate::transport::tcp::send(
                        &mut s,
                        crate::protocol::Kind::Goodbye,
                        0,
                        vec![],
                    );
                }
                return Ok(());
            }
            _ => println!(
                "Commands: connect IP[:Port], track PATH..., untrack PATH..., transfer, status, exit"
            ),
        }
    }
}

fn receive(code: String) -> Result<(), String> {
    let listener = crate::server::bind_listener()?;
    println!("Listening on 0.0.0.0:8090 with transfer code {code}");
    let stdin = io::stdin();
    let mut decision_all: Option<bool> = None;
    let mut pending = None;
    loop {
        let mut stream = match pending.take() {
            Some(stream) => stream,
            None => {
                listener
                    .accept()
                    .map_err(|e| format!("Accept failed: {e}"))?
                    .0
            }
        };
        let peer = match crate::client::read_request(&mut stream) {
            Ok(peer) => peer,
            Err(error) => {
                eprintln!("Invalid client request: {error}");
                let _ = crate::client::reject_request(&mut stream);
                continue;
            }
        };
        println!("Client request with transfer code: {peer}");
        let accept = if let Some(accept) = decision_all {
            accept
        } else {
            loop {
                print!("{peer} [y/N/ya/na] ");
                io::stdout().flush().map_err(|e| e.to_string())?;
                let mut answer = String::new();
                if stdin
                    .lock()
                    .read_line(&mut answer)
                    .map_err(|e| e.to_string())?
                    == 0
                {
                    let _ = crate::client::reject_request(&mut stream);
                    return Err("Input closed before the client request was decided".into());
                }
                match answer.trim().to_ascii_lowercase().as_str() {
                    "y" => break true,
                    "n" => break false,
                    "ya" => {
                        decision_all = Some(true);
                        break true;
                    }
                    "na" => {
                        decision_all = Some(false);
                        break false;
                    }
                    _ => println!("Enter y, N, ya, or na"),
                }
            }
        };
        if accept {
            match crate::client::accept_request(stream) {
                Ok(()) => println!("Transfer completed"),
                Err(error) => eprintln!("Transfer failed: {error}"),
            }
        } else {
            crate::client::reject_request(&mut stream)?;
        }
        pending = take_pending_connection(&listener);
        if pending.is_none() {
            return Ok(());
        }
    }
}

fn take_pending_connection(listener: &TcpListener) -> Option<TcpStream> {
    if listener.set_nonblocking(true).is_err() {
        return None;
    }
    let deadline = Instant::now() + Duration::from_millis(500);
    let stream = loop {
        match listener.accept() {
            Ok((stream, _)) => break Some(stream),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    break None;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(error) => {
                eprintln!("Accept failed: {error}");
                break None;
            }
        }
    };
    let _ = listener.set_nonblocking(false);
    stream
}

struct Queue {
    paths: Vec<PathBuf>,
    set: HashSet<PathBuf>,
}

impl Queue {
    fn new(p: Vec<PathBuf>) -> Self {
        let mut q = Self {
            paths: vec![],
            set: HashSet::new(),
        };
        q.track(p.into_iter());
        q
    }
    fn track(&mut self, it: impl Iterator<Item = PathBuf>) -> usize {
        let mut n = 0;
        for p in it {
            if self.set.insert(p.clone()) {
                self.paths.push(p);
                n += 1
            }
        }
        n
    }
    fn untrack(&mut self, it: impl Iterator<Item = PathBuf>) -> usize {
        let mut n = 0;
        for p in it {
            if self.set.remove(&p) {
                self.paths.retain(|x| x != &p);
                n += 1
            }
        }
        n
    }
    fn clear(&mut self) {
        self.paths.clear();
        self.set.clear()
    }
}

fn generate_code() -> String {
    let mut r = rand::thread_rng();
    (0..6)
        .map(|_| CHARS[r.gen_range(0..CHARS.len())] as char)
        .collect()
}

fn validate_code(s: &str) -> Result<String, String> {
    if !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric()) {
        Ok(s.into())
    } else {
        Err("Code must contain ASCII letters/digits".into())
    }
}

fn parse_target(s: &str) -> Result<SocketAddrV4, String> {
    let (ip, p) = s.rsplit_once(':').map_or((s, None), |(i, p)| (i, Some(p)));
    let ip = Ipv4Addr::from_str(ip).map_err(|_| "Expected IPv4 address[:port]".to_string())?;
    let p = p.map_or(Ok(PORT), |v| {
        v.parse::<u16>().map_err(|_| "Invalid port".to_string())
    })?;
    if p == 0 {
        return Err("Invalid port".into());
    }
    Ok(SocketAddrV4::new(ip, p))
}
