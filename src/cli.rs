use clap::{ArgAction, Parser, ValueEnum};
use rand::Rng;
use std::{
    cell::RefCell,
    collections::HashSet,
    io::{self, BufRead, IsTerminal, Write},
    net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
    path::PathBuf,
    str::FromStr,
    time::{Duration, Instant},
};

// CLI 默认网络参数和终端进度显示窗口大小。
const PORT: u16 = 8090;
const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
const VISIBLE_FILES: usize = 5;

// 两种模式分别对应一次性发送和可交互的长期会话。
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Mode {
    #[value(alias = "instant")]
    Default,
    Continuous,
}

// clap 根据该结构自动生成命令行参数解析器。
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
    #[arg(short, long, value_parser = clap::value_parser!(u16).range(1..))]
    port: Option<u16>,
}

// 解析参数并分派到发送、接收或持续模式入口。
pub fn run() -> Result<(), String> {
    let a = Args::parse();
    let code = a.name.unwrap_or_else(generate_code);
    let port = a.port.unwrap_or(PORT);
    if a.receive {
        if a.mode != Mode::Default {
            return Err("--receive is only available in default mode".into());
        }
        return receive(code, port);
    }
    match a.mode {
        Mode::Default => instant(
            a.target.ok_or("Default mode requires --target")?,
            code,
            a.files,
        ),
        Mode::Continuous => continuous(a.target, code, a.files, port),
    }
}

// 单次发送的同步主流程，直到接收端校验完成后才退出。
fn instant(addr: SocketAddrV4, code: String, paths: Vec<PathBuf>) -> Result<(), String> {
    if paths.is_empty() {
        return Err("--files is required".into());
    }
    println!("Connecting to {addr} (transfer code: {code})...");
    let mut s = crate::client::connect_with_approval(addr, &code, || {
        println!("Waiting for receiver's approval...");
    })?;
    println!("Receiver approved. Preparing files...");
    let progress = RefCell::new(BatchProgress::new());
    let result = crate::client::send_batch_with_progress(
        &mut s,
        &paths,
        |event| progress.borrow_mut().update(event),
        || {
            progress.borrow_mut().finish();
            println!("Waiting for receiver to verify files...");
        },
    );
    progress.borrow_mut().finish();
    result?;
    println!("Closing connection...");
    crate::client::finish(&mut s)?;
    println!("Transfer complete.");
    Ok(())
}

// 保存单次模式的文件进度，并负责终端重绘节流。
struct BatchProgress {
    files: Vec<FileProgress>,
    current: usize,
    last_update: Instant,
    terminal: bool,
    active: bool,
}

struct FileProgress {
    name: String,
    size: u64,
    sent: u64,
    started: Option<Instant>,
    complete: bool,
}

impl BatchProgress {
    fn new() -> Self {
        Self {
            files: Vec::new(),
            current: 0,
            last_update: Instant::now(),
            terminal: io::stdout().is_terminal(),
            active: false,
        }
    }

    // 将传输层事件合并到界面状态；非终端只输出文件完成信息。
    fn update(&mut self, event: crate::client::TransferProgress) {
        use crate::client::TransferProgress;
        // 收到事件后集中更新界面，网络线程无需直接打印。
        match event {
            TransferProgress::Started(files) => {
                let total: u64 = files.iter().map(|(_, size)| size).sum();
                println!(
                    "Sending {} item(s), {} total",
                    files.len(),
                    display_bytes(total as f64)
                );
                self.files = files
                    .into_iter()
                    .map(|(name, size)| FileProgress {
                        name,
                        size,
                        sent: 0,
                        started: None,
                        complete: false,
                    })
                    .collect();
                self.active = true;
                if self.terminal {
                    print!("\x1b[?25l");
                    for _ in 0..self.height() {
                        println!();
                    }
                    self.render();
                }
            }
            TransferProgress::Advanced { index, bytes } => {
                let file = &mut self.files[index];
                file.started.get_or_insert_with(Instant::now);
                file.sent = bytes.min(file.size);
                self.current = index;
                if self.terminal && self.last_update.elapsed() >= Duration::from_millis(80) {
                    self.render();
                }
            }
            TransferProgress::Completed { index } => {
                let file = &mut self.files[index];
                file.sent = file.size;
                file.complete = true;
                self.current = index;
                if self.terminal {
                    self.render();
                } else {
                    println!("Done: {} ({})", file.name, display_bytes(file.size as f64));
                }
            }
        }
    }

    fn height(&self) -> usize {
        1 + self.files.len().min(VISIBLE_FILES)
    }

    fn window_start(&self) -> usize {
        let visible = self.files.len().min(VISIBLE_FILES);
        if visible == 0 {
            0
        } else {
            (self.current + 1).saturating_sub(visible)
        }
    }

    // 终端使用 ANSI 控制码原位重绘进度条。
    fn render(&mut self) {
        self.last_update = Instant::now();
        let visible = self.files.len().min(VISIBLE_FILES);
        let start = self.window_start();
        let completed = self.files.iter().filter(|file| file.complete).count();
        print!(
            "\x1b[{}A\r\x1b[2KFiles: {completed}/{} | Showing {}-{}",
            self.height(),
            self.files.len(),
            if visible == 0 { 0 } else { start + 1 },
            start + visible
        );
        for file in &self.files[start..start + visible] {
            let ratio = if file.size == 0 {
                f64::from(file.complete)
            } else {
                file.sent as f64 / file.size as f64
            };
            let filled = ((ratio * 12.0).round() as usize).min(12);
            let name: String = file
                .name
                .chars()
                .map(|ch| if ch.is_control() { '_' } else { ch })
                .take(10)
                .collect();
            let speed = file.started.map_or(0.0, |time| {
                file.sent as f64 / time.elapsed().as_secs_f64().max(0.001)
            });
            print!(
                "\n\r\x1b[2K{:<10} [{}{}] {:>3}% {:>9} / {:<9} {:>10}/s",
                name,
                "=".repeat(filled),
                " ".repeat(12 - filled),
                (ratio * 100.0).round() as usize,
                display_bytes(file.sent as f64),
                display_bytes(file.size as f64),
                display_bytes(speed)
            );
        }
        println!();
        let _ = io::stdout().flush();
    }

    fn finish(&mut self) {
        if self.active {
            if self.terminal {
                self.render();
                print!("\x1b[?25h");
                let _ = io::stdout().flush();
            }
            self.active = false;
        }
    }
}

#[cfg(test)]
mod progress_tests {
    use super::{BatchProgress, FileProgress, VISIBLE_FILES};

    #[test]
    fn visible_file_window_tracks_current_file() {
        let mut progress = BatchProgress::new();
        progress.files = (0..8)
            .map(|index| FileProgress {
                name: index.to_string(),
                size: 1,
                sent: 0,
                started: None,
                complete: false,
            })
            .collect();
        assert_eq!(progress.height(), VISIBLE_FILES + 1);
        assert_eq!(progress.window_start(), 0);
        progress.current = 5;
        assert_eq!(progress.window_start(), 1);
        progress.current = 7;
        assert_eq!(progress.window_start(), 3);
    }
}

impl Drop for BatchProgress {
    fn drop(&mut self) {
        self.finish();
    }
}

fn display_bytes(bytes: f64) -> String {
    let units = ["B", "KiB", "MiB", "GiB"];
    let mut value = bytes;
    let mut unit = 0;
    while value >= 1024.0 && unit < units.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{value:.0} {}", units[unit])
    } else {
        format!("{value:.1} {}", units[unit])
    }
}

// 持续模式启动监听、连接会话和事件分发，并保留交互命令循环。
fn continuous(
    target: Option<SocketAddrV4>,
    code: String,
    files: Vec<PathBuf>,
    port: u16,
) -> Result<(), String> {
    use crate::session::{Direction, Event, Session};
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    };
    let (tx, rx) = mpsc::channel();
    let listener = crate::server::bind_listener(port)?;
    let claimed = std::sync::Arc::new(AtomicBool::new(false));
    let claim = claimed.clone();
    let listener_tx = tx.clone();
    std::thread::spawn(move || {
        for incoming in listener.incoming() {
            match incoming {
                Ok(mut stream) => {
                    let tx = listener_tx.clone();
                    let reject_tx = listener_tx.clone();
                    let claim = claim.clone();
                    std::thread::spawn(move || {
                        if claim.swap(true, Ordering::AcqRel) {
                            if crate::client::read_request(&mut stream).is_ok() {
                                let _ = crate::client::reject_request(&mut stream);
                            }
                            return;
                        }
                        match crate::session::accept(stream, tx) {
                            Ok(session) => {
                                let _ = reject_tx.send(Event::Connected(session));
                            }
                            Err(e) => {
                                claim.store(false, Ordering::Release);
                                let _ = reject_tx.send(Event::Notice(format!(
                                    "Incoming connection rejected: {e}"
                                )));
                            }
                        }
                    });
                }
                Err(e) => {
                    let _ = listener_tx.send(Event::Notice(format!("Listener error: {e}")));
                }
            }
        }
    });
    let sessions =
        std::sync::Arc::new(std::sync::Mutex::new(Vec::<std::sync::Arc<Session>>::new()));
    let queue = std::sync::Arc::new(std::sync::Mutex::new(Queue::new(files)));
    // 单独线程消费会话事件，避免网络线程直接修改命令行界面。
    let rs = sessions.clone();
    let rq = queue.clone();
    let prompt = code.clone();
    std::thread::spawn(move || {
        while let Ok(event) = rx.recv() {
            match event {
                Event::Connected(s) => {
                    rs.lock().unwrap().push(s);
                }
                Event::Closed(id) => {
                    let removed = {
                        let mut sessions = rs.lock().unwrap();
                        let previous_len = sessions.len();
                        sessions.retain(|session| session.id != id);
                        sessions.len() != previous_len
                    };
                    if removed {
                        print!("\r\x1b[2KPeer disconnected (session {id})\n{prompt}> ");
                        let _ = io::stdout().flush();
                    }
                }
                Event::Notice(text) => {
                    print!("\r\x1b[2K{text}\n{prompt}> ");
                    let _ = io::stdout().flush();
                }
                Event::Started(direction, files) => {
                    let label = if direction == Direction::Receiving {
                        "Files receiving..."
                    } else {
                        "Files sending..."
                    };
                    print!(
                        "\r\x1b[2K{label}\nFiles: 0/{} | Showing 1-{}\n{prompt}> ",
                        files.len(),
                        files.len().min(VISIBLE_FILES)
                    );
                    let _ = io::stdout().flush();
                }
                Event::BatchProgress(direction, index, name, bytes, size) => {
                    let sent = bytes.min(size);
                    let ratio = if size == 0 {
                        1.0
                    } else {
                        sent as f64 / size as f64
                    };
                    let filled = ((ratio * 12.0).round() as usize).min(12);
                    let elapsed = 0.001f64;
                    let speed = sent as f64 / elapsed;
                    let short = std::path::Path::new(&name)
                        .file_name()
                        .and_then(|part| part.to_str())
                        .unwrap_or(&name);
                    let short: String = short.chars().take(10).collect();
                    let direction = if direction == Direction::Receiving {
                        "Receiving"
                    } else {
                        "Sending"
                    };
                    let bar = format!("{}{}", "=".repeat(filled), " ".repeat(12 - filled));
                    let percent = (ratio * 100.0).round() as usize;
                    let mut line = String::new();
                    use std::fmt::Write as _;
                    let _ = write!(
                        line,
                        "{direction} {short:<10} [{bar}] {percent:>3}% {:>9} / {:<9} {:>10}/s",
                        display_bytes(sent as f64),
                        display_bytes(size as f64),
                        display_bytes(speed)
                    );
                    let _ = index;
                    print!("\r\x1b[2K{line}\n");
                    let _ = io::stdout().flush();
                }
                Event::Completed(direction, index) => {
                    let direction = if direction == Direction::Sending {
                        "Sending"
                    } else {
                        "Receiving"
                    };
                    print!(
                        "\r\x1b[2K{direction} file {} complete\n{prompt}> ",
                        index + 1
                    );
                    let _ = io::stdout().flush();
                }
                Event::TransferDone(paths, result) => {
                    if result.is_ok() {
                        for p in paths {
                            rq.lock().unwrap().untrack(std::iter::once(p));
                        }
                        print!("\r\x1b[2KTransfer complete\n{prompt}> ");
                        let _ = io::stdout().flush();
                    } else if let Err(error) = result {
                        print!("\r\x1b[2KTransfer failed: {error}; queue retained\n{prompt}> ");
                        let _ = io::stdout().flush();
                    }
                }
            }
        }
    });
    if let Some(addr) = target {
        for attempt in 1..=5 {
            match crate::client::connect_continuous(addr, &code) {
                Ok(stream) => {
                    claimed.store(true, Ordering::Release);
                    let s = Session::start(stream, tx.clone())?;
                    let _ = tx.send(Event::Connected(s));
                    break;
                }
                Err(e) => {
                    println!("Connection attempt {attempt}/5: {e}");
                    std::thread::sleep(Duration::from_secs(1));
                }
            }
        }
    }
    let stdin = io::stdin();
    loop {
        print!("{code}> ");
        io::stdout().flush().map_err(|e| e.to_string())?;
        let mut input = String::new();
        if stdin
            .lock()
            .read_line(&mut input)
            .map_err(|e| e.to_string())?
            == 0
        {
            return Ok(());
        }
        let Some(words) = shlex::split(input.trim()) else {
            println!("Invalid quoting");
            continue;
        };
        if words.is_empty() {
            continue;
        }
        // 命令只修改队列/会话状态，实际网络发送交给 Session 后台任务。
        match words[0].as_str() {
            "connect" if words.len() == 2 => {
                match parse_target(&words[1])
                    .and_then(|a| crate::client::connect_continuous(a, &code))
                {
                    Ok(stream) => match Session::start(stream, tx.clone()) {
                        Ok(s) => {
                            let _ = tx.send(Event::Connected(s));
                            println!("Connected")
                        }
                        Err(e) => println!("Connect failed: {e}"),
                    },
                    Err(e) => println!("Connect failed: {e}"),
                }
            }
            "track" if words.len() > 1 => println!(
                "Added {} path(s)",
                queue
                    .lock()
                    .unwrap()
                    .track(words[1..].iter().map(PathBuf::from))
            ),
            "untrack" if words.len() > 1 => println!(
                "Removed {} path(s)",
                queue
                    .lock()
                    .unwrap()
                    .untrack(words[1..].iter().map(PathBuf::from))
            ),
            "transfer" => {
                let s = sessions
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|s| !s.is_closed() && !s.is_sending())
                    .cloned();
                if let Some(s) = s {
                    if let Err(e) = s.transfer(queue.lock().unwrap().paths.clone()) {
                        println!("Transfer failed: {e}")
                    }
                } else {
                    println!("No connected peer available")
                }
            }
            "status" => {
                let ss = sessions.lock().unwrap();
                println!(
                    "Code: {code}\nStatus: {}\nQueued: {}",
                    if ss.iter().any(|s| !s.is_closed()) {
                        "Ready"
                    } else {
                        "Not connected"
                    },
                    queue.lock().unwrap().paths.len()
                )
            }
            "exit" => {
                for s in sessions.lock().unwrap().iter() {
                    s.close()
                }
                return Ok(());
            }
            _ => println!(
                "Commands: connect IP[:Port], track PATH..., untrack PATH..., transfer, status, exit"
            ),
        }
    }
}
// 单次接收模式逐个处理连接请求，并允许本次运行记住批量决定。
fn receive(code: String, port: u16) -> Result<(), String> {
    let listener = crate::server::bind_listener(port)?;
    println!("Listening on 0.0.0.0:{port} with transfer code {code}");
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
        let request = match crate::client::read_request(&mut stream) {
            Ok(request) => request,
            Err(error) => {
                eprintln!("Invalid client request: {error}");
                let _ = crate::client::reject_request(&mut stream);
                continue;
            }
        };
        if request.mode != crate::client::TransferMode::Instant {
            eprintln!("Rejected continuous-mode peer; use --mode continuous on both sides");
            crate::client::reject_request_with_reason(
                &mut stream,
                "Receiver requires single-transfer mode",
            )?;
            continue;
        }
        let peer = request.code;
        println!("Client request with transfer code: {peer}");
        // ya/na 将当前选择保存下来，后续请求沿用该决定。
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
            println!("Connected. Peer transfer code: {peer}");
            println!("Receiving files...");
            match crate::client::accept_request(stream) {
                Ok(()) => println!("Transfer completed"),
                Err(error) => eprintln!("Transfer failed: {error}"),
            }
            return Ok(());
        } else {
            crate::client::reject_request(&mut stream)?;
        }
        pending = take_pending_connection(&listener);
        if pending.is_none() {
            return Ok(());
        }
    }
}

// 拒绝请求后只短暂轮询已排队连接，随后恢复阻塞监听。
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

// 持续模式待发送路径队列；Vec 保序，HashSet 用于快速去重。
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

// 生成 6 位大写字母和数字组成的显示码。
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

// 只接受 IPv4 地址，可附带端口；省略端口时使用默认值。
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
