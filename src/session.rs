use crate::{
    client,
    protocol::{Frame, Kind, VERSION},
    transfer::{checksum, reader, writer},
    transport::tcp,
};
use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::Read,
    net::{Shutdown, TcpStream},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    thread,
    time::Duration,
};

// 全局递增 ID 用于区分本地会话和持续传输批次。
static NEXT_SESSION: AtomicU64 = AtomicU64::new(1);
static NEXT_BATCH: AtomicU64 = AtomicU64::new(1);
const CHUNK: usize = 64 * 1024;
const MAX_ENTRIES: usize = 100_000;
const ACK_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_CHUNK_ATTEMPTS: usize = 3;
const CHUNK_WINDOW: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Direction {
    Sending,
    Receiving,
}
// 会话线程通过通道向 CLI 发布状态，不直接操作交互界面。
pub enum Event {
    Connected(Arc<Session>),
    Closed(u64),
    Started(u64, Direction, Vec<(String, u64)>),
    BatchProgress(u64, Direction, usize, String, u64, u64),
    Completed(u64, Direction, usize),
    TransferDone(u64, Vec<PathBuf>, Result<(), String>),
    Notice(String),
}

// 一条 TCP 会话的共享状态：读循环独占读流，所有写入经过 Mutex 串行化。
pub struct Session {
    pub id: u64,
    writer: Mutex<TcpStream>,
    reply: Mutex<HashMap<u64, Sender<(Kind, Vec<u8>)>>>,
    sending: AtomicBool,
    closed: AtomicBool,
    events: Sender<Event>,
}

fn putstr(buf: &mut Vec<u8>, text: &str) {
    buf.extend((text.len() as u32).to_be_bytes());
    buf.extend(text.as_bytes());
}
fn getstr(buf: &mut &[u8]) -> Result<String, String> {
    if buf.len() < 4 {
        return Err("Missing path length".into());
    }
    let len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
    *buf = &buf[4..];
    if len > buf.len() {
        return Err("Truncated path".into());
    }
    let (text, rest) = buf.split_at(len);
    *buf = rest;
    String::from_utf8(text.to_vec()).map_err(|_| "Invalid UTF-8 path".into())
}
// 将接收端返回的拒绝原因附到发送端错误，便于界面显示具体失败点。
fn reply_error(fallback: &str, payload: &[u8]) -> String {
    let detail = String::from_utf8_lossy(payload).trim().to_owned();
    if detail.is_empty() {
        fallback.to_owned()
    } else {
        format!("{fallback}: {detail}")
    }
}
// 先拦截常见路径穿越形式；落盘时 writer 还会再次检查路径组件。
fn safe_path(name: &str) -> bool {
    let name = name.trim_end_matches('/');
    !name.is_empty()
        && !name.contains('\\')
        && !name.contains(':')
        && name
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
        && !Path::new(name).is_absolute()
}

impl Session {
    // 克隆 TCP 流分离读写方向，并启动持续读取对端帧的线程。
    pub fn start(stream: TcpStream, events: Sender<Event>) -> Result<Arc<Self>, String> {
        // 克隆句柄用于独立读取；写句柄保存在 Session 并由 Mutex 保护。
        let mut reader = stream.try_clone().map_err(|e| e.to_string())?;
        let session = Arc::new(Self {
            id: NEXT_SESSION.fetch_add(1, Ordering::Relaxed),
            writer: Mutex::new(stream),
            reply: Mutex::new(HashMap::new()),
            sending: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            events,
        });
        let s = Arc::clone(&session);
        thread::spawn(move || {
            if let Err(error) = s.read_loop(&mut reader) {
                let _ = s
                    .events
                    .send(Event::Notice(format!("Connection ended: {error}")));
            }
            // 读循环退出意味着连接不可继续使用，清理等待回复并关闭双向流。
            s.closed.store(true, Ordering::Release);
            s.reply.lock().unwrap().clear();
            // 半关闭写方向，确保已排队的 GoodbyeAck 发出后对端收到 EOF。
            let _ = s.writer.lock().unwrap().shutdown(Shutdown::Write);
            let _ = s.events.send(Event::Closed(s.id));
        });
        Ok(session)
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
    pub fn is_sending(&self) -> bool {
        self.sending.load(Ordering::Acquire)
    }

    fn send(&self, kind: Kind, id: u64, payload: Vec<u8>) -> Result<(), String> {
        if self.is_closed() {
            return Err("Connection is closed".into());
        }
        tcp::send(&mut self.writer.lock().unwrap(), kind, id, payload)
    }
    pub fn close(&self) {
        if self.is_closed() {
            return;
        }
        // 对端读循环负责回复 GoodbyeAck 并退出，随后本地读线程发布 Closed。
        let _ = self.send(Kind::Goodbye, 0, vec![]);
    }
    // 每个会话同一时刻只允许一个本地发送任务。
    pub fn transfer(self: &Arc<Self>, paths: Vec<PathBuf>) -> Result<(), String> {
        if self.is_closed() {
            return Err("Connection is closed".into());
        }
        if self.sending.swap(true, Ordering::AcqRel) {
            return Err("Transfer already in progress".into());
        }
        let s = Arc::clone(self);
        let batch_id = NEXT_BATCH.fetch_add(1, Ordering::Relaxed);
        thread::spawn(move || {
            let result = s.send_batch(batch_id, &paths);
            s.sending.store(false, Ordering::Release);
            let _ = s.events.send(Event::TransferDone(batch_id, paths, result));
        });
        Ok(())
    }
    // 清单只含元数据；文件正文在批准后按块读取、等待确认并有限重传。
    fn send_batch(&self, batch_id: u64, paths: &[PathBuf]) -> Result<(), String> {
        let entries = reader::collect(paths)?;
        if entries.is_empty() || entries.len() > MAX_ENTRIES {
            return Err("Invalid number of entries".into());
        }
        if entries.iter().any(|entry| !safe_path(&entry.name)) {
            return Err("Unsafe path in queue".into());
        }
        let (tx, rx) = mpsc::channel();
        self.reply.lock().unwrap().insert(batch_id, tx);
        let mut data_phase = false;
        let result = (|| {
            self.events
                .send(Event::Started(
                    batch_id,
                    Direction::Sending,
                    entries.iter().map(|e| (e.name.clone(), e.size)).collect(),
                ))
                .ok();
            self.send(
                Kind::Begin,
                batch_id,
                (entries.len() as u32).to_be_bytes().to_vec(),
            )?;
            for (index, entry) in entries.iter().enumerate() {
                let mut payload = Vec::new();
                payload.extend((index as u32).to_be_bytes());
                putstr(&mut payload, &entry.name);
                payload.extend(entry.size.to_be_bytes());
                payload.extend(entry.hash);
                self.send(Kind::Entry, batch_id, payload)?;
            }
            match rx
                .recv()
                .map_err(|_| "Connection closed before manifest approval".to_string())?
            {
                (Kind::Accept, _) => data_phase = true,
                (Kind::Reject, payload) => {
                    return Err(reply_error("Receiver rejected manifest", &payload));
                }
                _ => return Err("Unexpected response to manifest".into()),
            }
            for (index, entry) in entries.iter().enumerate() {
                if let Some(source) = &entry.source {
                    let mut file = File::open(source).map_err(|e| e.to_string())?;
                    let mut hasher = checksum::hasher();
                    let mut sent = 0u64;
                    let mut sequence = 0u64;
                    let mut buffer = vec![0u8; CHUNK];
                    loop {
                        let mut window = Vec::with_capacity(CHUNK_WINDOW);
                        for _ in 0..CHUNK_WINDOW {
                            let count = file.read(&mut buffer).map_err(|e| e.to_string())?;
                            if count == 0 {
                                break;
                            }
                            let chunk = &buffer[..count];
                            checksum::update(&mut hasher, chunk);
                            let mut payload = Vec::with_capacity(12 + count);
                            payload.extend((index as u32).to_be_bytes());
                            payload.extend(sequence.to_be_bytes());
                            payload.extend_from_slice(chunk);
                            window.push((sequence, payload, count));
                            sequence += 1;
                        }
                        if window.is_empty() {
                            break;
                        }
                        for (_, payload, _) in &window {
                            self.send(Kind::Data, batch_id, payload.clone())?;
                        }
                        let mut acknowledged = HashSet::new();
                        let mut attempts = 1;
                        while acknowledged.len() < window.len() {
                            let deadline = std::time::Instant::now() + ACK_TIMEOUT;
                            while acknowledged.len() < window.len() {
                                let remaining =
                                    deadline.saturating_duration_since(std::time::Instant::now());
                                if remaining.is_zero() {
                                    break;
                                }
                                match rx.recv_timeout(remaining) {
                                    Ok((Kind::DataAck, ack)) if ack.len() == 12 => {
                                        let ack_index = u32::from_be_bytes(ack[..4].try_into().unwrap()) as usize;
                                        let ack_sequence = u64::from_be_bytes(ack[4..12].try_into().unwrap());
                                        if ack_index == index && window.iter().any(|item| item.0 == ack_sequence) { acknowledged.insert(ack_sequence); }
                                    }
                                    Ok((Kind::DataNack, nack)) if nack.len() == 12 => {
                                        let nack_index = u32::from_be_bytes(nack[..4].try_into().unwrap()) as usize;
                                        let expected = u64::from_be_bytes(nack[4..12].try_into().unwrap());
                                        if nack_index != index { return Err("Receiver requested a chunk outside the current window".into()); }
                                        if let Some((_, payload, _)) = window.iter().find(|item| item.0 == expected) { self.send(Kind::Data, batch_id, payload.clone())?; }
                                    }
                                    Ok((Kind::Reject, payload)) => return Err(reply_error("Receiver rejected data", &payload)),
                                    Ok(_) => return Err("Unexpected response while waiting for data acknowledgement".into()),
                                    Err(mpsc::RecvTimeoutError::Timeout) => break,
                                    Err(mpsc::RecvTimeoutError::Disconnected) => return Err("Connection closed before data acknowledgement".into()),
                                }
                            }
                            if acknowledged.len() == window.len() {
                                break;
                            }
                            if attempts >= MAX_CHUNK_ATTEMPTS {
                                return Err("No acknowledgement for data window".into());
                            }
                            for (seq, payload, _) in &window {
                                if !acknowledged.contains(seq) {
                                    self.send(Kind::Data, batch_id, payload.clone())?;
                                }
                            }
                            attempts += 1;
                        }
                        for (_, _, count) in window {
                            sent += count as u64;
                            self.events
                                .send(Event::BatchProgress(
                                    batch_id,
                                    Direction::Sending,
                                    index,
                                    entry.name.clone(),
                                    sent,
                                    entry.size,
                                ))
                                .ok();
                        }
                    }
                    if sent != entry.size || checksum::finish(hasher) != entry.hash {
                        return Err(format!("Source changed during transfer: {}", entry.name));
                    }
                }
                self.events
                    .send(Event::Completed(batch_id, Direction::Sending, index))
                    .ok();
            }
            self.send(Kind::End, batch_id, vec![])?;
            data_phase = false;
            match rx
                .recv()
                .map_err(|_| "Connection closed before transfer result".to_string())?
            {
                (Kind::Result, _) => Ok(()),
                (Kind::Reject, payload) => {
                    Err(reply_error("Receiver failed to verify transfer", &payload))
                }
                _ => Err("Unexpected response to transfer".into()),
            }
        })();
        if result.is_err() && data_phase {
            self.close();
        }
        self.reply.lock().unwrap().remove(&batch_id);
        result
    }

    fn send_chunk(
        &self,
        batch_id: u64,
        index: usize,
        sequence: u64,
        chunk: &[u8],
        rx: &Receiver<(Kind, Vec<u8>)>,
    ) -> Result<(), String> {
        let mut payload = Vec::with_capacity(12 + chunk.len());
        payload.extend((index as u32).to_be_bytes());
        payload.extend(sequence.to_be_bytes());
        payload.extend_from_slice(chunk);
        for attempt in 0..MAX_CHUNK_ATTEMPTS {
            self.send(Kind::Data, batch_id, payload.clone())?;
            let deadline = std::time::Instant::now() + ACK_TIMEOUT;
            loop {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match rx.recv_timeout(remaining) {
                    Ok((Kind::DataAck, ack)) if ack.len() == 12 => {
                        let ack_index = u32::from_be_bytes(ack[..4].try_into().unwrap()) as usize;
                        let ack_sequence = u64::from_be_bytes(ack[4..12].try_into().unwrap());
                        if ack_index == index && ack_sequence == sequence {
                            return Ok(());
                        }
                    }
                    Ok((Kind::DataNack, nack)) if nack.len() == 12 => {
                        let expected_index =
                            u32::from_be_bytes(nack[..4].try_into().unwrap()) as usize;
                        let expected_sequence = u64::from_be_bytes(nack[4..12].try_into().unwrap());
                        if expected_index != index || expected_sequence != sequence {
                            return Err(
                                "Receiver requested a chunk outside the current window".into()
                            );
                        }
                        break;
                    }
                    Ok((Kind::Reject, payload)) => {
                        return Err(reply_error("Receiver rejected data", &payload));
                    }
                    Ok(_) => {
                        return Err(
                            "Unexpected response while waiting for data acknowledgement".into()
                        );
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => break,
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        return Err("Connection closed before data acknowledgement".into());
                    }
                }
            }
            if attempt + 1 == MAX_CHUNK_ATTEMPTS {
                break;
            }
        }
        Err(format!("No acknowledgement for data chunk {sequence}"))
    }
    // 会话接收循环同时处理对端数据和本地发送任务所等待的回复。
    fn read_loop(&self, stream: &mut TcpStream) -> Result<(), String> {
        let mut incoming: Option<Incoming> = None;
        loop {
            // 一个循环迭代处理一帧；响应帧交给发送任务，数据帧推进入站状态。
            let frame = tcp::recv(stream)?;
            match frame.kind {
                Kind::Accept | Kind::Result | Kind::Reject | Kind::DataAck | Kind::DataNack => {
                    if let Some(reply) = self.reply.lock().unwrap().get(&frame.id) {
                        reply.send((frame.kind, frame.payload)).ok();
                    }
                }
                Kind::Begin => {
                    if incoming.is_some() || frame.payload.len() != 4 {
                        return Err("Invalid transfer begin".into());
                    }
                    let count = u32::from_be_bytes(frame.payload[..4].try_into().unwrap()) as usize;
                    if count == 0 || count > MAX_ENTRIES {
                        self.send(Kind::Reject, frame.id, vec![])?;
                        return Err("Invalid manifest count".into());
                    }
                    incoming = Some(Incoming::new(frame.id, count));
                }
                Kind::Entry => {
                    let batch = incoming.as_mut().ok_or("Manifest without transfer begin")?;
                    batch.entry(&frame)?;
                    if batch.entries.len() == batch.count {
                        self.events
                            .send(Event::Started(
                                batch.id,
                                Direction::Receiving,
                                batch
                                    .entries
                                    .iter()
                                    .map(|e| (e.name.clone(), e.size))
                                    .collect(),
                            ))
                            .ok();
                        self.send(Kind::Accept, batch.id, vec![])?;
                    }
                }
                Kind::Data => {
                    let batch = incoming.as_mut().ok_or("Data without transfer begin")?;
                    match batch.data(&frame)? {
                        ChunkResult::Duplicate { index, sequence } => {
                            let mut ack = Vec::with_capacity(12);
                            ack.extend((index as u32).to_be_bytes());
                            ack.extend(sequence.to_be_bytes());
                            self.send(Kind::DataAck, batch.id, ack)?;
                        }
                        ChunkResult::Gap { index, expected } => {
                            let mut nack = Vec::with_capacity(12);
                            nack.extend((index as u32).to_be_bytes());
                            nack.extend(expected.to_be_bytes());
                            self.send(Kind::DataNack, batch.id, nack)?;
                        }
                        ChunkResult::Accepted {
                            index,
                            sequence,
                            bytes,
                            complete,
                        } => {
                            let name = batch.entries[index].name.clone();
                            let size = batch.entries[index].size;
                            self.events
                                .send(Event::BatchProgress(
                                    batch.id,
                                    Direction::Receiving,
                                    index,
                                    name,
                                    bytes,
                                    size,
                                ))
                                .ok();
                            if complete {
                                self.events
                                    .send(Event::Completed(batch.id, Direction::Receiving, index))
                                    .ok();
                            }
                            let mut ack = Vec::with_capacity(12);
                            ack.extend((index as u32).to_be_bytes());
                            ack.extend(sequence.to_be_bytes());
                            self.send(Kind::DataAck, batch.id, ack)?;
                        }
                    }
                }
                Kind::End => {
                    let batch = incoming.take().ok_or("End without transfer begin")?;
                    let batch_id = batch.id;
                    match batch.finish() {
                        Ok(()) => {
                            self.send(Kind::Result, batch_id, vec![1])?;
                            self.events
                                .send(Event::Notice("Files received".into()))
                                .ok();
                        }
                        Err(e) => {
                            self.send(Kind::Reject, batch_id, e.as_bytes().to_vec())?;
                            self.events
                                .send(Event::Notice(format!("Receive failed: {e}")))
                                .ok();
                        }
                    }
                }
                Kind::Goodbye => {
                    // 先确认对端主动关闭，再让接收线程发布 Closed 事件。
                    self.send(Kind::GoodbyeAck, 0, vec![])?;
                    return Ok(());
                }
                Kind::GoodbyeAck => return Ok(()),
                _ => return Err("Unexpected frame in continuous session".into()),
            }
        }
    }
}

// 一个清单项的磁盘暂存、增量摘要和下一个期望块序号。
struct Received {
    name: String,
    size: u64,
    hash: [u8; 32],
    bytes: u64,
    next_sequence: u64,
    hasher: Option<checksum::Hasher>,
    staged: Option<writer::StagedFile>,
}
struct Incoming {
    id: u64,
    count: usize,
    entries: Vec<Received>,
    names: HashSet<String>,
}
enum ChunkResult {
    Accepted {
        index: usize,
        sequence: u64,
        bytes: u64,
        complete: bool,
    },
    Duplicate {
        index: usize,
        sequence: u64,
    },
    Gap {
        index: usize,
        expected: u64,
    },
}
impl Incoming {
    fn new(id: u64, count: usize) -> Self {
        Self {
            id,
            count,
            entries: Vec::new(),
            names: HashSet::new(),
        }
    }

    fn entry(&mut self, frame: &Frame) -> Result<(), String> {
        if self.entries.len() >= self.count || frame.id != self.id || frame.payload.len() < 4 {
            return Err("Invalid manifest index".into());
        }
        let index = u32::from_be_bytes(frame.payload[..4].try_into().unwrap()) as usize;
        if index != self.entries.len() {
            return Err("Invalid manifest index".into());
        }
        let mut p = &frame.payload[4..];
        let name = getstr(&mut p)?;
        if !safe_path(&name) || !self.names.insert(name.clone()) || p.len() != 40 {
            return Err("Invalid manifest entry".into());
        }
        let size = u64::from_be_bytes(p[..8].try_into().unwrap());
        let hash: [u8; 32] = p[8..40].try_into().unwrap();
        let directory = name.ends_with('/');
        if directory && (size != 0 || hash != checksum::digest(&[])) {
            return Err("Invalid directory entry".into());
        }
        self.entries.push(Received {
            name,
            size,
            hash,
            bytes: 0,
            next_sequence: 0,
            hasher: if directory {
                None
            } else {
                Some(checksum::hasher())
            },
            staged: None,
        });
        Ok(())
    }

    fn data(&mut self, frame: &Frame) -> Result<ChunkResult, String> {
        if self.entries.len() != self.count || frame.id != self.id || frame.payload.len() < 12 {
            return Err("Invalid file chunk".into());
        }
        let index = u32::from_be_bytes(frame.payload[..4].try_into().unwrap()) as usize;
        let entry = self.entries.get_mut(index).ok_or("Invalid file index")?;
        if entry.name.ends_with('/') {
            return Err("Directory cannot contain data".into());
        }
        let sequence = u64::from_be_bytes(frame.payload[4..12].try_into().unwrap());
        let chunk = &frame.payload[12..];
        if sequence < entry.next_sequence {
            return Ok(ChunkResult::Duplicate { index, sequence });
        }
        if sequence > entry.next_sequence {
            return Ok(ChunkResult::Gap {
                index,
                expected: entry.next_sequence,
            });
        }
        if chunk.is_empty() || chunk.len() as u64 > entry.size.saturating_sub(entry.bytes) {
            return Err("Invalid file chunk length".into());
        }
        if entry.staged.is_none() {
            entry.staged = Some(writer::stage(Path::new("ufx_received"), &entry.name)?);
        }
        entry
            .staged
            .as_mut()
            .ok_or("Missing staging file")?
            .write_all(chunk)?;
        checksum::update(entry.hasher.as_mut().ok_or("Missing file hasher")?, chunk);
        entry.bytes += chunk.len() as u64;
        entry.next_sequence += 1;
        let complete = entry.bytes == entry.size;
        if complete {
            entry.staged.as_mut().unwrap().seal()?;
        }
        Ok(ChunkResult::Accepted {
            index,
            sequence,
            bytes: entry.bytes,
            complete,
        })
    }

    // 先验证整批文件，再逐个原子替换目标文件。
    fn finish(self) -> Result<(), String> {
        for entry in &self.entries {
            let digest = match &entry.hasher {
                Some(hasher) => checksum::finish(hasher.clone()),
                None => checksum::digest(&[]),
            };
            if entry.bytes != entry.size || digest != entry.hash {
                return Err(format!("Checksum mismatch: {}", entry.name));
            }
        }
        for mut entry in self.entries {
            if entry.name.ends_with('/') {
                writer::create_dir(Path::new("ufx_received"), &entry.name)?;
            } else {
                let staged = match entry.staged.take() {
                    Some(staged) => staged,
                    None => writer::stage(Path::new("ufx_received"), &entry.name)?,
                };
                staged.commit()?;
            }
        }
        Ok(())
    }
}

// 完成 Hello 握手后将连接交给持续会话管理。
pub fn accept(stream: TcpStream, events: Sender<Event>) -> Result<Arc<Session>, String> {
    let mut stream = stream;
    let request = client::read_request(&mut stream)?;
    accept_request(stream, request, events)
}

pub fn accept_request(
    mut stream: TcpStream,
    request: client::ClientRequest,
    events: Sender<Event>,
) -> Result<Arc<Session>, String> {
    if request.mode != client::TransferMode::Continuous {
        client::reject_request_with_reason(&mut stream, "Receiver requires continuous mode")?;
        return Err("Peer uses single-transfer mode".into());
    }
    tcp::send(&mut stream, Kind::HelloAck, 0, vec![VERSION, 0])?;
    events
        .send(Event::Notice(format!(
            "Connected. Peer transfer code: {}",
            request.code
        )))
        .ok();
    Session::start(stream, events)
}
#[cfg(test)]
mod tests {
    use super::{Event, Session};
    use std::{
        fs,
        net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
        path::PathBuf,
        sync::mpsc,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };

    #[test]
    fn connected_peer_can_transfer_after_handshake() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, listener.local_addr().unwrap().port());
        let (server_tx, server_rx) = mpsc::channel();
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            super::accept(stream, server_tx).unwrap()
        });
        let (client_tx, client_rx) = mpsc::channel();
        let stream = crate::client::connect_continuous(addr, "CLIENT1").unwrap();
        let client = Session::start(stream, client_tx).unwrap();
        let server_session = server.join().unwrap();
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!("handshake-{nonce}.txt");
        let source = std::env::temp_dir().join(&name);
        let received = PathBuf::from("ufx_received").join(&name);
        let large_data = (0..180_000).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        fs::write(&source, &large_data).unwrap();

        client.transfer(vec![source.clone()]).unwrap();
        loop {
            match client_rx.recv_timeout(Duration::from_secs(5)).unwrap() {
                Event::TransferDone(_, _, Ok(())) => break,
                Event::TransferDone(_, _, Err(error)) => panic!("transfer failed: {error}"),
                _ => {}
            }
        }
        assert_eq!(fs::read(&received).unwrap(), large_data);

        fs::remove_file(source).unwrap();
        fs::remove_file(received).unwrap();
        client.close();
        let wait_for_close = |rx: &mpsc::Receiver<Event>| {
            loop {
                match rx.recv_timeout(Duration::from_secs(5)).unwrap() {
                    Event::Closed(_) => break,
                    _ => {}
                }
            }
        };
        wait_for_close(&client_rx);
        wait_for_close(&server_rx);
        server_session.close();
    }
    #[test]
    fn incoming_chunk_sequence_acks_duplicates_without_appending_twice() {
        use crate::{
            protocol::{Frame, Kind},
            transfer::checksum,
        };
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!("sequence-{nonce}.bin");
        let mut batch = super::Incoming::new(11, 1);
        let mut entry = Vec::new();
        entry.extend(0u32.to_be_bytes());
        entry.extend((name.len() as u32).to_be_bytes());
        entry.extend(name.as_bytes());
        entry.extend(3u64.to_be_bytes());
        entry.extend(checksum::digest(b"abc"));
        batch
            .entry(&Frame {
                kind: Kind::Entry,
                id: 11,
                payload: entry,
            })
            .unwrap();

        let make_data = |sequence: u64, bytes: &[u8]| {
            let mut payload = Vec::new();
            payload.extend(0u32.to_be_bytes());
            payload.extend(sequence.to_be_bytes());
            payload.extend(bytes);
            Frame {
                kind: Kind::Data,
                id: 11,
                payload,
            }
        };
        assert!(matches!(
            batch.data(&make_data(0, b"a")).unwrap(),
            super::ChunkResult::Accepted { .. }
        ));
        assert!(matches!(
            batch.data(&make_data(0, b"a")).unwrap(),
            super::ChunkResult::Duplicate { .. }
        ));
        assert!(matches!(
            batch.data(&make_data(2, b"c")).unwrap(),
            super::ChunkResult::Gap { expected: 1, .. }
        ));
        assert!(matches!(
            batch.data(&make_data(1, b"bc")).unwrap(),
            super::ChunkResult::Accepted { complete: true, .. }
        ));
        batch.finish().unwrap();
        let received = PathBuf::from("ufx_received").join(&name);
        assert_eq!(fs::read(&received).unwrap(), b"abc");
        fs::remove_file(received).unwrap();
        let _ = fs::remove_dir("ufx_received");
    }

    #[test]
    fn both_peers_can_transfer_at_the_same_time() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, listener.local_addr().unwrap().port());
        let accept = std::thread::spawn(move || listener.accept().unwrap().0);
        let left = TcpStream::connect(addr).unwrap();
        let right = accept.join().unwrap();
        let (left_tx, left_rx) = mpsc::channel();
        let (right_tx, right_rx) = mpsc::channel();
        let a = Session::start(left, left_tx).unwrap();
        let b = Session::start(right, right_tx).unwrap();
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let an = format!("duplex-{nonce}-a.txt");
        let bn = format!("duplex-{nonce}-b.txt");
        let ap = std::env::temp_dir().join(&an);
        let bp = std::env::temp_dir().join(&bn);
        fs::write(&ap, b"from A").unwrap();
        fs::write(&bp, b"from B").unwrap();
        a.transfer(vec![ap.clone()]).unwrap();
        b.transfer(vec![bp.clone()]).unwrap();
        let wait = |rx: &mpsc::Receiver<Event>| {
            loop {
                match rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("transfer event timeout")
                {
                    Event::TransferDone(_, _, Ok(())) => break,
                    Event::TransferDone(_, _, Err(e)) => panic!("transfer failed: {e}"),
                    _ => {}
                }
            }
        };
        wait(&left_rx);
        wait(&right_rx);
        let root = PathBuf::from("ufx_received");
        assert_eq!(fs::read(root.join(&an)).unwrap(), b"from A");
        assert_eq!(fs::read(root.join(&bn)).unwrap(), b"from B");
        fs::remove_file(root.join(an)).unwrap();
        fs::remove_file(root.join(bn)).unwrap();
        let _ = fs::remove_dir(root);
        fs::remove_file(ap).unwrap();
        fs::remove_file(bp).unwrap();
        a.close();
        b.close();
    }
}
