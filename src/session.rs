use crate::{
    client,
    protocol::{Frame, Kind},
    transfer::{checksum, reader, writer},
    transport::tcp,
};
use std::{
    collections::{HashMap, HashSet},
    net::{Shutdown, TcpStream},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, Sender},
    },
    thread,
};

// 全局递增 ID 用于区分本地会话和持续传输批次。
static NEXT_SESSION: AtomicU64 = AtomicU64::new(1);
static NEXT_BATCH: AtomicU64 = AtomicU64::new(1);
const CHUNK: usize = 64 * 1024;
const MAX_ENTRIES: usize = 100_000;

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
    // 发送端先提交清单等待 Accept，再发送数据块并等待最终 Result。
    fn send_batch(&self, batch_id: u64, paths: &[PathBuf]) -> Result<(), String> {
        let entries = reader::collect(paths)?;
        if entries.is_empty() || entries.len() > MAX_ENTRIES {
            return Err("Invalid number of entries".into());
        }
        if entries.iter().any(|(name, _)| !safe_path(name)) {
            return Err("Unsafe path in queue".into());
        }
        // 先按批次 ID 登记回复通道，接收线程才能把 Accept/Result 送回发送任务。
        let (tx, rx) = mpsc::channel();
        self.reply.lock().unwrap().insert(batch_id, tx);
        let result = (|| {
            self.events
                .send(Event::Started(
                    batch_id,
                    Direction::Sending,
                    entries
                        .iter()
                        .map(|(n, d)| (n.clone(), d.len() as u64))
                        .collect(),
                ))
                .ok();
            self.send(
                Kind::Begin,
                batch_id,
                (entries.len() as u32).to_be_bytes().to_vec(),
            )?;
            for (index, (name, bytes)) in entries.iter().enumerate() {
                let mut payload = Vec::new();
                payload.extend((index as u32).to_be_bytes());
                putstr(&mut payload, name);
                payload.extend((bytes.len() as u64).to_be_bytes());
                payload.extend(checksum::digest(bytes));
                self.send(Kind::Entry, batch_id, payload)?;
            }
            let (kind, payload) = rx
                .recv()
                .map_err(|_| "Connection closed before manifest approval".to_string())?;
            match kind {
                Kind::Accept => {}
                Kind::Reject => return Err(reply_error("Receiver rejected manifest", &payload)),
                _ => return Err("Unexpected response to manifest".into()),
            }
            // 每个 Data 帧带条目序号，接收端可按序号追加到对应文件缓存。
            for (index, (_, bytes)) in entries.iter().enumerate() {
                for (part, chunk) in bytes.chunks(CHUNK).enumerate() {
                    let mut payload = Vec::with_capacity(4 + chunk.len());
                    payload.extend((index as u32).to_be_bytes());
                    payload.extend(chunk);
                    self.send(Kind::Data, batch_id, payload)?;
                    let sent = ((part + 1) * CHUNK).min(bytes.len()) as u64;
                    self.events
                        .send(Event::BatchProgress(
                            batch_id,
                            Direction::Sending,
                            index,
                            entries[index].0.clone(),
                            sent,
                            bytes.len() as u64,
                        ))
                        .ok();
                }
                self.events
                    .send(Event::Completed(batch_id, Direction::Sending, index))
                    .ok();
            }
            self.send(Kind::End, batch_id, vec![])?;
            let (kind, payload) = rx
                .recv()
                .map_err(|_| "Connection closed before transfer result".to_string())?;
            match kind {
                Kind::Result => Ok(()),
                Kind::Reject => Err(reply_error("Receiver failed to verify transfer", &payload)),
                _ => Err("Unexpected response to transfer".into()),
            }
        })();
        self.reply.lock().unwrap().remove(&batch_id);
        result
    }
    // 会话接收循环同时处理对端数据和本地发送任务所等待的回复。
    fn read_loop(&self, stream: &mut TcpStream) -> Result<(), String> {
        let mut incoming: Option<Incoming> = None;
        loop {
            // 一个循环迭代处理一帧；响应帧交给发送任务，数据帧推进入站状态。
            let frame = tcp::recv(stream)?;
            match frame.kind {
                Kind::Accept | Kind::Result | Kind::Reject => {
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
                    let (index, bytes) = batch.data(&frame)?;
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
                    if bytes == batch.entries[index].size {
                        self.events
                            .send(Event::Completed(batch.id, Direction::Receiving, index))
                            .ok();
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

// 一个清单项及其接收缓存；当前持续模式仍将完整文件暂存在内存。
struct Received {
    name: String,
    size: u64,
    hash: [u8; 32],
    bytes: Vec<u8>,
}
// 单个入站批次的状态，按顺序验证 Entry 并按序号归集 Data。
struct Incoming {
    id: u64,
    count: usize,
    entries: Vec<Received>,
    names: HashSet<String>,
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
    fn entry(&mut self, f: &Frame) -> Result<(), String> {
        // 清单必须属于当前批次且按连续序号到达，避免条目错配。
        if self.entries.len() >= self.count || f.id != self.id || f.payload.len() < 4 {
            return Err("Invalid manifest index".into());
        }
        let index = u32::from_be_bytes(f.payload[..4].try_into().unwrap()) as usize;
        if index != self.entries.len() {
            return Err("Invalid manifest index".into());
        }
        let mut p = &f.payload[4..];
        let name = getstr(&mut p)?;
        if !safe_path(&name) || !self.names.insert(name.clone()) || p.len() != 40 {
            return Err("Invalid manifest entry".into());
        }
        // 固定字段依次是大小和 32 字节摘要，剩余字节必须恰好用完。
        let size = u64::from_be_bytes(p[..8].try_into().unwrap());
        if name.ends_with('/') && size != 0 {
            return Err("Directory has file data".into());
        }
        let hash = p[8..].try_into().unwrap();
        self.entries.push(Received {
            name,
            size,
            hash,
            bytes: Vec::new(),
        });
        Ok(())
    }

    fn data(&mut self, f: &Frame) -> Result<(usize, u64), String> {
        if self.entries.len() != self.count || f.id != self.id || f.payload.len() < 5 {
            return Err("Invalid file chunk".into());
        }
        let index = u32::from_be_bytes(f.payload[..4].try_into().unwrap()) as usize;
        let entry = self.entries.get_mut(index).ok_or("Invalid file index")?;
        // 前 4 字节是条目序号，余下部分才是文件数据。
        let chunk = &f.payload[4..];
        if entry.name.ends_with('/') {
            return Err("Invalid file chunk length".into());
        }
        entry.bytes.extend_from_slice(chunk);
        Ok((index, entry.bytes.len() as u64))
    }
    // End 到达后先整体校验每项，再写入接收目录。
    fn finish(self) -> Result<(), String> {
        for entry in &self.entries {
            if entry.bytes.len() as u64 != entry.size
                || checksum::digest(&entry.bytes) != entry.hash
            {
                return Err(format!("Checksum mismatch: {}", entry.name));
            }
        }
        for entry in self.entries {
            writer::write(Path::new("ufx_received"), &entry.name, &entry.bytes)?;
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
    tcp::send(&mut stream, Kind::HelloAck, 0, vec![1, 0])?;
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
        fs::write(&source, b"queued before connection").unwrap();

        client.transfer(vec![source.clone()]).unwrap();
        loop {
            match client_rx.recv_timeout(Duration::from_secs(5)).unwrap() {
                Event::TransferDone(_, _, Ok(())) => break,
                Event::TransferDone(_, _, Err(error)) => panic!("transfer failed: {error}"),
                _ => {}
            }
        }
        assert_eq!(fs::read(&received).unwrap(), b"queued before connection");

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
