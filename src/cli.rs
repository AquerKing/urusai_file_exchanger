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

#[cfg(windows)]
struct WindowsVtMode {
    handle: windows_sys::Win32::Foundation::HANDLE,
    original: u32,
}

#[cfg(windows)]
impl WindowsVtMode {
    fn enable() -> io::Result<Self> {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::System::Console::{
            ENABLE_VIRTUAL_TERMINAL_PROCESSING, GetConsoleMode, SetConsoleMode,
        };
        let handle = io::stdout().as_raw_handle() as windows_sys::Win32::Foundation::HANDLE;
        let mut original = 0;
        if unsafe { GetConsoleMode(handle, &mut original) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { SetConsoleMode(handle, original | ENABLE_VIRTUAL_TERMINAL_PROCESSING) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { handle, original })
    }
}

#[cfg(windows)]
impl Drop for WindowsVtMode {
    fn drop(&mut self) {
        unsafe {
            windows_sys::Win32::System::Console::SetConsoleMode(self.handle, self.original);
        }
    }
}

// 保存单次模式的文件进度，并负责终端重绘节流。
struct BatchProgress {
    files: Vec<FileProgress>,
    current: usize,
    last_update: Instant,
    terminal: bool,
    active: bool,
    #[cfg(windows)]
    _vt_mode: Option<WindowsVtMode>,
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
        #[cfg(windows)]
        let vt_mode = if io::stdout().is_terminal() {
            WindowsVtMode::enable().ok()
        } else {
            None
        };
        Self {
            files: Vec::new(),
            current: 0,
            last_update: Instant::now(),
            terminal: io::stdout().is_terminal(),
            active: false,
            #[cfg(windows)]
            _vt_mode: vt_mode,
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
    fn continuous_progress_is_a_single_rewritable_line() {
        let state = super::ContinuousProgress::new(
            crate::session::Direction::Sending,
            vec![("sample.bin".into(), 8)],
        );
        let line = super::continuous_progress_line(&state);
        assert!(line.starts_with("\r\x1b[2K"));
        assert!(!line.contains('\n'));
        assert!(line.contains("sample.bin"));
    }

    #[test]
    fn command_line_moves_and_edits_utf8_at_character_boundaries() {
        let mut line = super::CommandLine::new(false);
        line.insert('你');
        line.insert('好');
        line.move_left();
        line.insert('呀');
        assert_eq!(line.text, "你呀好");
        line.delete();
        assert_eq!(line.text, "你呀");
        line.move_left();
        line.backspace();
        assert_eq!(line.text, "呀");
        assert_eq!(line.cursor, 0);
    }

    #[cfg(not(windows))]
    #[test]
    fn terminal_key_decoder_handles_home_end_delete_and_utf8() {
        use std::io::Cursor;
        let mut input = Cursor::new("\x1b[H\x1b[F\x1b[3~你".as_bytes());
        assert!(matches!(
            super::decode_terminal_key(&mut input).unwrap(),
            Some(super::ConsoleKey::Home)
        ));
        assert!(matches!(
            super::decode_terminal_key(&mut input).unwrap(),
            Some(super::ConsoleKey::End)
        ));
        assert!(matches!(
            super::decode_terminal_key(&mut input).unwrap(),
            Some(super::ConsoleKey::Delete)
        ));
        assert!(matches!(
            super::decode_terminal_key(&mut input).unwrap(),
            Some(super::ConsoleKey::Char('你'))
        ));
    }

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
    use crate::session::{Event, Session};
    #[cfg(windows)]
    let _vt_mode = if io::stdout().is_terminal() {
        WindowsVtMode::enable().ok()
    } else {
        None
    };
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    };
    let (tx, rx) = mpsc::channel();
    let listener = crate::server::bind_listener(port)?;
    let claimed = std::sync::Arc::new(AtomicBool::new(false));
    let pending = std::sync::Arc::new(std::sync::Mutex::new(
        None::<(TcpStream, crate::client::ClientRequest)>,
    ));
    let approval_prompt = std::sync::Arc::new(std::sync::Mutex::new(None::<String>));
    let claim = claimed.clone();
    let listener_pending = pending.clone();
    let listener_approval_prompt = approval_prompt.clone();
    let listener_tx = tx.clone();
    std::thread::spawn(move || {
        for incoming in listener.incoming() {
            match incoming {
                Ok(mut stream) => {
                    let reject_tx = listener_tx.clone();
                    let claim = claim.clone();
                    let listener_pending = listener_pending.clone();
                    let listener_approval_prompt = listener_approval_prompt.clone();
                    std::thread::spawn(move || {
                        if claim.swap(true, Ordering::AcqRel) {
                            if crate::client::read_request(&mut stream).is_ok() {
                                let _ = crate::client::reject_request(&mut stream);
                            }
                            return;
                        }
                        match crate::client::read_request(&mut stream) {
                            Ok(request)
                                if request.mode == crate::client::TransferMode::Continuous =>
                            {
                                let code = request.code.clone();
                                *listener_pending.lock().unwrap() = Some((stream, request));
                                let text = format!("Request from {code} [y/N/ya/na]");
                                *listener_approval_prompt.lock().unwrap() = Some(text.clone());
                                let _ = reject_tx.send(Event::Notice(text));
                            }
                            Ok(_) => {
                                let _ = crate::client::reject_request_with_reason(
                                    &mut stream,
                                    "Receiver requires continuous mode",
                                );
                                claim.store(false, Ordering::Release);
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
    // 事件线程维护各批次状态，并把当前更新写回同一终端行。
    let rs = sessions.clone();
    let rq = queue.clone();
    let event_claim = claimed.clone();
    let prompt = code.clone();
    let terminal_output = io::stdout().is_terminal();
    std::thread::spawn(move || {
        let mut progress = std::collections::HashMap::<u64, ContinuousProgress>::new();
        let mut last_progress_render = std::collections::HashMap::<u64, Instant>::new();
        while let Ok(event) = rx.recv() {
            match event {
                Event::Connected(s) => rs.lock().unwrap().push(s),
                Event::Closed(id) => {
                    event_claim.store(false, Ordering::Release);
                    let removed = {
                        let mut sessions = rs.lock().unwrap();
                        let old_len = sessions.len();
                        sessions.retain(|session| session.id != id);
                        sessions.len() != old_len
                    };
                    if removed {
                        if terminal_output {
                            clear_progress_line();
                        }
                        println!("Peer disconnected (session {id})");
                        print!("{prompt}> ");
                        let _ = io::stdout().flush();
                    }
                }
                Event::Notice(text) => {
                    if terminal_output {
                        clear_progress_line();
                    }
                    if text.starts_with("Request from ") {
                        print!("{text} ");
                    } else {
                        println!("{text}");
                        print!("{prompt}> ");
                    }
                    let _ = io::stdout().flush();
                }
                Event::Started(id, direction, files) => {
                    progress.insert(id, ContinuousProgress::new(direction, files));
                    last_progress_render.insert(id, Instant::now());
                    if terminal_output {
                        render_continuous_progress(progress.get(&id).unwrap());
                    }
                }
                Event::BatchProgress(id, direction, index, _name, bytes, _size) => {
                    if let Some(state) = progress.get_mut(&id) {
                        state.direction = direction;
                        if let Some(file) = state.files.get_mut(index) {
                            file.sent = bytes.min(file.size);
                        }
                        state.current = index;
                        let now = Instant::now();
                        let last = last_progress_render.entry(id).or_insert(now);
                        if terminal_output && now.duration_since(*last) >= Duration::from_millis(80)
                        {
                            render_continuous_progress(state);
                            *last = now;
                        }
                    }
                }
                Event::Completed(id, _direction, index) => {
                    if let Some(state) = progress.get_mut(&id) {
                        if let Some(file) = state.files.get_mut(index) {
                            file.sent = file.size;
                            file.complete = true;
                        }
                        state.current = index;
                        if terminal_output {
                            render_continuous_progress(state);
                        }
                    }
                }
                Event::TransferDone(id, paths, result) => {
                    if result.is_ok() {
                        for path in paths {
                            rq.lock().unwrap().untrack(std::iter::once(path));
                        }
                    }
                    progress.remove(&id);
                    last_progress_render.remove(&id);
                    if terminal_output {
                        clear_progress_line();
                    }
                    match result {
                        Ok(()) => println!("Transfer complete"),
                        Err(error) => println!("Transfer failed: {error}; queue retained"),
                    }
                    print!("{prompt}> ");
                    let _ = io::stdout().flush();
                }
            }
        }
    });
    if let Some(addr) = target {
        for attempt in 1..=5 {
            match crate::client::connect_continuous_with_approval(addr, &code, || {
                println!("Waiting for peer approval...")
            }) {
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
    let mut command_line = CommandLine::new(io::stdin().is_terminal());
    command_line.approval_prompt = Some(approval_prompt.clone());
    let mut decision_all: Option<bool> = None;
    loop {
        let Some(input) = command_line.read(&code).map_err(|e| e.to_string())? else {
            return Ok(());
        };
        let Some(words) = shlex::split(input.trim()) else {
            println!("Invalid quoting");
            continue;
        };
        if words.is_empty() {
            continue;
        }
        // 命令只修改队列/会话状态，实际网络发送交给 Session 后台任务。
        match words[0].as_str() {
            answer @ ("y" | "n" | "ya" | "na") if words.len() == 1 => {
                if pending.lock().unwrap().is_some() {
                    let accept = match answer {
                        "y" | "ya" => true,
                        _ => false,
                    };
                    if answer == "ya" {
                        decision_all = Some(true);
                    } else if answer == "na" {
                        decision_all = Some(false);
                    }
                    let decision = decision_all.unwrap_or(accept);
                    *approval_prompt.lock().unwrap() = None;
                    if let Some((stream, request)) = pending.lock().unwrap().take() {
                        if decision {
                            match crate::session::accept_request(stream, request, tx.clone()) {
                                Ok(s) => {
                                    let _ = tx.send(Event::Connected(s));
                                }
                                Err(e) => {
                                    claimed.store(false, Ordering::Release);
                                    println!("Connect failed: {e}");
                                }
                            }
                        } else {
                            let mut stream = stream;
                            let _ = crate::client::reject_request(&mut stream);
                            claimed.store(false, Ordering::Release);
                            println!("Connection rejected");
                        }
                    }
                } else {
                    println!("No pending connection request");
                }
            }
            "connect" if words.len() == 2 => {
                match parse_target(&words[1]).and_then(|a| {
                    crate::client::connect_continuous_with_approval(a, &code, || {
                        println!("Waiting for peer approval...")
                    })
                }) {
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
            "disconnect" => {
                let ss = sessions.lock().unwrap();
                let mut count = 0;
                for session in ss.iter().filter(|s| !s.is_closed()) {
                    session.close();
                    count += 1;
                }
                println!("Disconnected {count} peer(s)");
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
                "Commands: connect IP[:Port], track PATH..., untrack PATH..., transfer, disconnect, status, exit"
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

struct ContinuousFileProgress {
    name: String,
    size: u64,
    sent: u64,
    complete: bool,
}

struct ContinuousProgress {
    direction: crate::session::Direction,
    files: Vec<ContinuousFileProgress>,
    current: usize,
}

impl ContinuousProgress {
    fn new(direction: crate::session::Direction, files: Vec<(String, u64)>) -> Self {
        Self {
            direction,
            files: files
                .into_iter()
                .map(|(name, size)| ContinuousFileProgress {
                    name,
                    size,
                    sent: 0,
                    complete: size == 0,
                })
                .collect(),
            current: 0,
        }
    }
}

fn clear_progress_line() {
    print!("\r\x1b[2K");
    let _ = io::stdout().flush();
}

fn continuous_progress_line(state: &ContinuousProgress) -> String {
    let completed = state.files.iter().filter(|file| file.complete).count();
    let file = state.files.get(state.current);
    let label = if state.direction == crate::session::Direction::Receiving {
        "Receiving"
    } else {
        "Sending"
    };
    let mut line = format!("\r\x1b[2K{label} {completed}/{}", state.files.len());
    if let Some(file) = file {
        let sent = file.sent.min(file.size);
        let ratio = if file.size == 0 {
            f64::from(file.complete)
        } else {
            sent as f64 / file.size as f64
        };
        let filled = ((ratio * 16.0).round() as usize).min(16);
        let name = std::path::Path::new(&file.name)
            .file_name()
            .and_then(|part| part.to_str())
            .unwrap_or(&file.name);
        let name: String = name
            .chars()
            .filter(|ch| !ch.is_control())
            .take(18)
            .collect();
        use std::fmt::Write as _;
        let _ = write!(
            line,
            " | {} [{:<18}] [{}{}] {:>3}% {:>9}/{:<9}",
            state.current + 1,
            name,
            "=".repeat(filled),
            " ".repeat(16 - filled),
            (ratio * 100.0).round() as usize,
            display_bytes(sent as f64),
            display_bytes(file.size as f64)
        );
    }
    line
}

fn render_continuous_progress(state: &ContinuousProgress) {
    print!("{}", continuous_progress_line(state));
    let _ = io::stdout().flush();
}

// 持续模式终端输入缓冲区，支持基本光标移动和字符插入。
struct CommandLine {
    text: String,
    cursor: usize,
    terminal: bool,
    approval_prompt: Option<std::sync::Arc<std::sync::Mutex<Option<String>>>>,
}

impl CommandLine {
    fn new(terminal: bool) -> Self {
        Self {
            text: String::new(),
            cursor: 0,
            terminal,
            approval_prompt: None,
        }
    }

    fn insert(&mut self, ch: char) {
        self.text.insert(self.cursor, ch);
        self.cursor += ch.len_utf8();
    }

    fn move_left(&mut self) {
        if self.cursor > 0 {
            self.cursor = self.text[..self.cursor]
                .char_indices()
                .last()
                .map_or(0, |(i, _)| i);
        }
    }

    fn move_right(&mut self) {
        if self.cursor < self.text.len() {
            self.cursor += self.text[self.cursor..].chars().next().unwrap().len_utf8();
        }
    }

    fn backspace(&mut self) {
        if self.cursor > 0 {
            let start = self.text[..self.cursor].char_indices().last().unwrap().0;
            self.text.drain(start..self.cursor);
            self.cursor = start;
        }
    }

    fn delete(&mut self) {
        if self.cursor < self.text.len() {
            let end = self.cursor + self.text[self.cursor..].chars().next().unwrap().len_utf8();
            self.text.drain(self.cursor..end);
        }
    }

    fn redraw(&self, prompt: &str) {
        let approval = self
            .approval_prompt
            .as_ref()
            .and_then(|state| state.lock().unwrap().clone());
        let (label, suffix) = approval
            .as_deref()
            .map_or((prompt, "> "), |label| (label, " "));
        let tail = self.text[self.cursor..].chars().count();
        print!("\r\x1b[2K{label}{suffix}{}", self.text);
        if tail > 0 {
            print!("\x1b[{tail}D");
        }
        let _ = io::stdout().flush();
    }

    fn read(&mut self, prompt: &str) -> io::Result<Option<String>> {
        if !self.terminal {
            let approval = self
                .approval_prompt
                .as_ref()
                .and_then(|state| state.lock().unwrap().clone());
            if let Some(label) = approval {
                print!("{label} ");
            } else {
                print!("{prompt}> ");
            }
            io::stdout().flush()?;
            let mut input = String::new();
            return if io::stdin().lock().read_line(&mut input)? == 0 {
                Ok(None)
            } else {
                Ok(Some(input))
            };
        }
        #[cfg(unix)]
        let _terminal_mode = UnixTerminalMode::raw()?;
        self.text.clear();
        self.cursor = 0;
        self.redraw(prompt);
        loop {
            let Some(key) = read_console_key()? else {
                return Ok(None);
            };
            {
                match key {
                    ConsoleKey::Char(ch) => self.insert(ch),
                    ConsoleKey::Enter => {
                        println!();
                        return Ok(Some(std::mem::take(&mut self.text)));
                    }
                    ConsoleKey::Eof => return Ok(None),
                    ConsoleKey::Left => self.move_left(),
                    ConsoleKey::Right => self.move_right(),
                    ConsoleKey::Home => self.cursor = 0,
                    ConsoleKey::End => self.cursor = self.text.len(),
                    ConsoleKey::Backspace => self.backspace(),
                    ConsoleKey::Delete => self.delete(),
                    ConsoleKey::Other => {}
                }
                self.redraw(prompt);
            }
        }
    }
}

#[derive(Clone, Copy)]
enum ConsoleKey {
    Char(char),
    Enter,
    Eof,
    Left,
    Right,
    Home,
    End,
    Backspace,
    Delete,
    Other,
}

#[cfg(windows)]
fn read_console_key() -> io::Result<Option<ConsoleKey>> {
    use std::ffi::c_void;
    use std::os::windows::io::AsRawHandle;
    #[derive(Clone, Copy)]
    #[repr(C)]
    struct KeyEventRecord {
        key_down: i32,
        repeat: u16,
        virtual_key: u16,
        scan: u16,
        unicode: u16,
        control: u32,
    }
    #[repr(C)]
    union Event {
        key: KeyEventRecord,
        padding: [u8; 16],
    }
    #[repr(C)]
    struct InputRecord {
        kind: u16,
        event: Event,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn ReadConsoleInputW(
            handle: *mut c_void,
            record: *mut InputRecord,
            length: u32,
            read: *mut u32,
        ) -> i32;
    }
    let handle = io::stdin().as_raw_handle() as *mut c_void;
    loop {
        let mut record = InputRecord {
            kind: 0,
            event: Event { padding: [0; 16] },
        };
        let mut count = 0;
        if unsafe { ReadConsoleInputW(handle, &mut record, 1, &mut count) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if count == 0 || record.kind != 1 {
            continue;
        }
        let key = unsafe { record.event.key };
        if key.key_down == 0 {
            continue;
        }
        let mapped = match key.virtual_key {
            0x0D => ConsoleKey::Enter,
            0x1A => ConsoleKey::Eof,
            0x25 => ConsoleKey::Left,
            0x27 => ConsoleKey::Right,
            0x24 => ConsoleKey::Home,
            0x23 => ConsoleKey::End,
            0x08 => ConsoleKey::Backspace,
            0x2E => ConsoleKey::Delete,
            _ if key.unicode != 0 => {
                ConsoleKey::Char(char::from_u32(key.unicode as u32).unwrap_or('\u{fffd}'))
            }
            _ => ConsoleKey::Other,
        };
        return Ok(Some(mapped));
    }
}

#[cfg(not(windows))]
fn read_console_key() -> io::Result<Option<ConsoleKey>> {
    use std::io::Read;
    decode_terminal_key(&mut io::stdin().lock())
}

#[cfg(unix)]
struct UnixTerminalMode {
    fd: std::os::fd::RawFd,
    original: libc::termios,
}

#[cfg(unix)]
impl UnixTerminalMode {
    fn raw() -> io::Result<Self> {
        use std::os::fd::AsRawFd;
        let stdin = io::stdin();
        let fd = stdin.as_raw_fd();
        let mut original = std::mem::MaybeUninit::<libc::termios>::uninit();
        if unsafe { libc::tcgetattr(fd, original.as_mut_ptr()) } == -1 {
            return Err(io::Error::last_os_error());
        }
        let original = unsafe { original.assume_init() };
        let mut raw = original;
        unsafe { libc::cfmakeraw(&mut raw) };
        // Keep newline-to-CRLF output processing; cfmakeraw disables OPOST,
        // which makes each println continue at the previous column.
        raw.c_oflag = original.c_oflag;
        if unsafe { libc::tcsetattr(fd, libc::TCSANOW, &raw) } == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { fd, original })
    }
}

#[cfg(unix)]
impl Drop for UnixTerminalMode {
    fn drop(&mut self) {
        unsafe {
            libc::tcsetattr(self.fd, libc::TCSANOW, &self.original);
        }
    }
}

#[cfg(not(windows))]
fn decode_terminal_key(reader: &mut impl std::io::Read) -> io::Result<Option<ConsoleKey>> {
    let mut first = [0; 1];
    if reader.read(&mut first)? == 0 {
        return Ok(None);
    }
    let key = match first[0] {
        b'\r' | b'\n' => ConsoleKey::Enter,
        0x04 => ConsoleKey::Eof,
        0x7f | 0x08 => ConsoleKey::Backspace,
        0x1b => decode_escape(reader)?,
        byte if byte.is_ascii() && !byte.is_ascii_control() => ConsoleKey::Char(byte as char),
        lead => {
            let width = match lead {
                0xC2..=0xDF => 2,
                0xE0..=0xEF => 3,
                0xF0..=0xF4 => 4,
                _ => return Ok(Some(ConsoleKey::Other)),
            };
            let mut encoded = vec![lead; width];
            reader.read_exact(&mut encoded[1..])?;
            match std::str::from_utf8(&encoded)
                .ok()
                .and_then(|text| text.chars().next())
            {
                Some(ch) => ConsoleKey::Char(ch),
                None => ConsoleKey::Other,
            }
        }
    };
    Ok(Some(key))
}

#[cfg(not(windows))]
fn decode_escape(reader: &mut impl std::io::Read) -> io::Result<ConsoleKey> {
    let mut prefix = [0; 1];
    reader.read_exact(&mut prefix)?;
    if prefix[0] != b'[' && prefix[0] != b'O' {
        return Ok(ConsoleKey::Other);
    }
    let mut sequence = Vec::new();
    loop {
        let mut byte = [0; 1];
        reader.read_exact(&mut byte)?;
        sequence.push(byte[0]);
        if (0x40..=0x7e).contains(&byte[0]) {
            break;
        }
        if sequence.len() > 8 {
            return Ok(ConsoleKey::Other);
        }
    }
    Ok(match sequence.as_slice() {
        [b'D'] => ConsoleKey::Left,
        [b'C'] => ConsoleKey::Right,
        [b'H'] | [b'1', b'~'] | [b'7', b'~'] => ConsoleKey::Home,
        [b'F'] | [b'4', b'~'] | [b'8', b'~'] => ConsoleKey::End,
        [b'3', b'~'] => ConsoleKey::Delete,
        _ => ConsoleKey::Other,
    })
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
