use crate::{
    protocol::{Kind, MAX_FRAME, VERSION},
    transfer::{checksum, reader, writer},
    transport::tcp,
};
use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::Read,
    net::{SocketAddrV4, TcpListener, TcpStream},
    path::Path,
    time::{Duration, Instant},
};

const CHUNK_ACK_TIMEOUT: Duration = Duration::from_secs(1);
const CHUNK_RETRIES: usize = 3;
const CHUNK_WINDOW: usize = 16;

// 字符串统一用大端序 u32 字节长度前缀，路径内容按 UTF-8 编码。
fn putstr(v: &mut Vec<u8>, s: &str) {
    v.extend((s.len() as u32).to_be_bytes());
    v.extend(s.as_bytes())
}

fn getstr(c: &mut &[u8]) -> Result<String, String> {
    if c.len() < 4 {
        return Err("Malformed string".into());
    }
    let n = u32::from_be_bytes(c[..4].try_into().unwrap()) as usize;
    *c = &c[4..];
    if c.len() < n {
        return Err("Malformed string".into());
    }
    let (s, r) = c.split_at(n);
    *c = r;
    String::from_utf8(s.to_vec()).map_err(|e| e.to_string())
}

// 单次模式连接使用普通文件批次协议。
pub fn connect(addr: SocketAddrV4, code: &str) -> Result<TcpStream, String> {
    connect_with_approval(addr, code, || {})
}

// 持续模式连接会在 Hello 中声明会话协议，避免与单次接收端错配。
pub fn connect_continuous(addr: SocketAddrV4, code: &str) -> Result<TcpStream, String> {
    connect_with_mode(addr, code, TransferMode::Continuous, || {})
}

pub fn connect_continuous_with_approval(
    addr: SocketAddrV4,
    code: &str,
    waiting: impl FnOnce(),
) -> Result<TcpStream, String> {
    connect_with_mode(addr, code, TransferMode::Continuous, waiting)
}

// 发 Hello 并等待接收端确认；等待回调仅用于 CLI 提示。
pub fn connect_with_approval(
    addr: SocketAddrV4,
    code: &str,
    waiting: impl FnOnce(),
) -> Result<TcpStream, String> {
    connect_with_mode(addr, code, TransferMode::Instant, waiting)
}

fn connect_with_mode(
    addr: SocketAddrV4,
    code: &str,
    mode: TransferMode,
    waiting: impl FnOnce(),
) -> Result<TcpStream, String> {
    let mut s = TcpStream::connect(addr).map_err(|e| e.to_string())?;
    let mut payload = vec![VERSION, mode as u8];
    putstr(&mut payload, code);
    tcp::send(&mut s, Kind::Hello, 1, payload)?;
    waiting();
    let response = tcp::recv(&mut s)?;
    if response.kind != Kind::HelloAck {
        return Err(String::from_utf8_lossy(&response.payload).into_owned());
    }
    Ok(s)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum TransferMode {
    Instant = 0,
    Continuous = 1,
}

pub struct ClientRequest {
    pub code: String,
    pub mode: TransferMode,
}
pub fn send_batch(s: &mut TcpStream, paths: &[std::path::PathBuf]) -> Result<(), String> {
    send_batch_with_progress(s, paths, |_| {}, || {})
}

// 单次发送过程向 CLI 暴露的进度事件。
pub enum TransferProgress {
    Started(Vec<(String, u64)>),
    Advanced { index: usize, bytes: u64 },
    Completed { index: usize },
}

// 单次模式先流式扫描生成清单，再流式发送数据块并逐块等待确认。
pub fn send_batch_with_progress(
    s: &mut TcpStream,
    paths: &[std::path::PathBuf],
    mut progress: impl FnMut(TransferProgress),
    awaiting_result: impl FnOnce(),
) -> Result<(), String> {
    let entries = reader::collect(paths)?;
    progress(TransferProgress::Started(
        entries.iter().map(|e| (e.name.clone(), e.size)).collect(),
    ));
    tcp::send(
        s,
        Kind::Begin,
        2,
        (entries.len() as u32).to_be_bytes().to_vec(),
    )?;
    for (index, entry) in entries.iter().enumerate() {
        let mut payload = Vec::new();
        putstr(&mut payload, &entry.name);
        payload.extend(entry.size.to_be_bytes());
        payload.extend(entry.hash);
        tcp::send(s, Kind::Entry, index as u64 + 3, payload)?;
    }
    if tcp::recv(s)?.kind != Kind::Accept {
        return Err("Receiver rejected transfer".into());
    }

    let mut ack_reader = tcp::FrameReader::new();
    for (index, entry) in entries.iter().enumerate() {
        if let Some(source) = &entry.source {
            let mut file = File::open(source).map_err(|e| e.to_string())?;
            let mut hasher = checksum::hasher();
            let mut sent = 0u64;
            let mut sequence = 0u64;
            let mut buffer = vec![
                0u8;
                MAX_FRAME
                    .saturating_sub(entry.name.len() + 16)
                    .min(256 * 1024)
            ];
            if buffer.is_empty() {
                return Err("Path is too long for a data frame".into());
            }
            loop {
                let mut window = Vec::with_capacity(CHUNK_WINDOW);
                for _ in 0..CHUNK_WINDOW {
                    let count = file.read(&mut buffer).map_err(|e| e.to_string())?;
                    if count == 0 {
                        break;
                    }
                    let chunk = &buffer[..count];
                    checksum::update(&mut hasher, chunk);
                    let mut payload = Vec::new();
                    putstr(&mut payload, &entry.name);
                    payload.extend(sequence.to_be_bytes());
                    payload.extend_from_slice(chunk);
                    window.push((sequence, payload, count));
                    sequence += 1;
                }
                if window.is_empty() {
                    break;
                }
                for (seq, payload, _) in &window {
                    tcp::send(s, Kind::Data, index as u64 + 3, payload.clone())?;
                    let _ = seq;
                }
                let mut acknowledged = std::collections::HashSet::new();
                let mut attempts = 1;
                while acknowledged.len() < window.len() {
                    let deadline = Instant::now() + CHUNK_ACK_TIMEOUT;
                    while acknowledged.len() < window.len() {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            break;
                        }
                        match ack_reader.recv_timeout(s, remaining)? {
                            Some(frame)
                                if frame.id == index as u64 + 3
                                    && (frame.kind == Kind::DataAck
                                        || frame.kind == Kind::DataNack) =>
                            {
                                if frame.payload.len() != 8 {
                                    return Err("Malformed data acknowledgement".into());
                                }
                                let ack_seq =
                                    u64::from_be_bytes(frame.payload[..8].try_into().unwrap());
                                if frame.kind == Kind::DataAck
                                    && window.iter().any(|item| item.0 == ack_seq)
                                {
                                    acknowledged.insert(ack_seq);
                                } else if frame.kind == Kind::DataNack {
                                    if let Some((_, payload, _)) =
                                        window.iter().find(|item| item.0 == ack_seq)
                                    {
                                        tcp::send(
                                            s,
                                            Kind::Data,
                                            index as u64 + 3,
                                            payload.clone(),
                                        )?;
                                    }
                                }
                            }
                            Some(_) => {
                                return Err(
                                    "Unexpected frame while waiting for data acknowledgement"
                                        .into(),
                                );
                            }
                            None => break,
                        }
                    }
                    if acknowledged.len() == window.len() {
                        break;
                    }
                    if attempts >= CHUNK_RETRIES {
                        return Err("No acknowledgement for data window".into());
                    }
                    for (seq, payload, _) in &window {
                        if !acknowledged.contains(seq) {
                            tcp::send(s, Kind::Data, index as u64 + 3, payload.clone())?;
                        }
                    }
                    attempts += 1;
                }
                for (_, _, count) in window {
                    sent += count as u64;
                    progress(TransferProgress::Advanced { index, bytes: sent });
                }
            }
            if sent != entry.size || checksum::finish(hasher) != entry.hash {
                return Err(format!("Source changed during transfer: {}", entry.name));
            }
        }
        progress(TransferProgress::Completed { index });
    }
    tcp::send(s, Kind::End, 0, vec![])?;
    awaiting_result();
    let result = tcp::recv(s)?;
    if result.kind == Kind::Result {
        Ok(())
    } else {
        Err("Transfer failed".into())
    }
}

fn send_chunk_with_retry(
    stream: &mut TcpStream,
    reader: &mut tcp::FrameReader,
    id: u64,
    sequence: u64,
    payload: Vec<u8>,
) -> Result<(), String> {
    for attempt in 0..CHUNK_RETRIES {
        tcp::send(stream, Kind::Data, id, payload.clone())?;
        let deadline = Instant::now() + CHUNK_ACK_TIMEOUT;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match reader.recv_timeout(stream, remaining)? {
                Some(frame) if frame.kind == Kind::DataAck && frame.id == id => {
                    if frame.payload.len() != 8 {
                        return Err("Malformed data acknowledgement".into());
                    }
                    let acknowledged = u64::from_be_bytes(frame.payload[..8].try_into().unwrap());
                    if acknowledged == sequence {
                        return Ok(());
                    }
                }
                Some(frame) if frame.kind == Kind::DataNack && frame.id == id => {
                    if frame.payload.len() != 8 {
                        return Err("Malformed data negative acknowledgement".into());
                    }
                    let expected = u64::from_be_bytes(frame.payload[..8].try_into().unwrap());
                    if expected != sequence {
                        return Err("Receiver requested a different data chunk".into());
                    }
                    break;
                }
                Some(_) => {
                    return Err("Unexpected frame while waiting for data acknowledgement".into());
                }
                None => break,
            }
        }
        if attempt + 1 == CHUNK_RETRIES {
            break;
        }
    }
    Err(format!("No acknowledgement for data chunk {sequence}"))
}

// 单次接收端流式写临时文件；校验通过后才原子替换目标文件。
pub fn accept_request(mut s: TcpStream) -> Result<(), String> {
    tcp::send(&mut s, Kind::HelloAck, 0, vec![VERSION, 0])?;
    loop {
        let begin = tcp::recv(&mut s)?;
        if begin.kind == Kind::Goodbye {
            tcp::send(&mut s, Kind::GoodbyeAck, 0, vec![])?;
            return Ok(());
        }
        if begin.kind != Kind::Begin || begin.payload.len() != 4 {
            return Err("Expected transfer begin".into());
        }
        let count = u32::from_be_bytes(begin.payload[..4].try_into().unwrap()) as usize;
        if count == 0 || count > 100_000 {
            return Err("Invalid manifest count".into());
        }
        let mut entries = Vec::with_capacity(count);
        let mut names = HashSet::new();
        for index in 0..count {
            let frame = tcp::recv(&mut s)?;
            if frame.kind != Kind::Entry || frame.id != index as u64 + 3 {
                return Err("Expected manifest entry".into());
            }
            let mut cursor = frame.payload.as_slice();
            let name = getstr(&mut cursor)?;
            if cursor.len() != 40 || !names.insert(name.clone()) {
                return Err("Invalid manifest entry".into());
            }
            let size = u64::from_be_bytes(cursor[..8].try_into().unwrap());
            let hash: [u8; 32] = cursor[8..40].try_into().unwrap();
            entries.push((name, size, hash));
        }
        tcp::send(&mut s, Kind::Accept, 0, vec![])?;
        let root = Path::new("ufx_received");
        let mut previous = HashMap::<u64, (String, u64)>::new();
        for (index, (name, size, expected_hash)) in entries.into_iter().enumerate() {
            if name.ends_with('/') {
                if size != 0 || expected_hash != checksum::digest(&[]) {
                    return Err("Invalid directory entry".into());
                }
                writer::create_dir(root, &name)?;
                continue;
            }
            let mut staged = writer::stage(root, &name)?;
            let mut hasher = checksum::hasher();
            let mut received = 0u64;
            let mut expected_sequence = 0u64;
            let frame_id = index as u64 + 3;
            while received < size {
                let frame = tcp::recv(&mut s)?;
                if frame.kind != Kind::Data {
                    return Err("Expected file data frame".into());
                }
                if let Some((old_name, old_sequence)) = previous.get(&frame.id) {
                    if frame.id != frame_id {
                        let mut p = frame.payload.as_slice();
                        let got = getstr(&mut p)?;
                        if got == *old_name && p.len() >= 8 {
                            let seq = u64::from_be_bytes(p[..8].try_into().unwrap());
                            if seq <= *old_sequence {
                                send_data_ack(&mut s, frame.id, seq)?;
                                continue;
                            }
                        }
                    }
                }
                if frame.id != frame_id {
                    return Err("Data frame belongs to the wrong file".into());
                }
                let mut p = frame.payload.as_slice();
                if getstr(&mut p)? != name || p.len() < 8 {
                    return Err("File data mismatch".into());
                }
                let sequence = u64::from_be_bytes(p[..8].try_into().unwrap());
                let chunk = &p[8..];
                if sequence < expected_sequence {
                    send_data_ack(&mut s, frame_id, sequence)?;
                    continue;
                }
                if sequence > expected_sequence {
                    send_data_nack(&mut s, frame_id, expected_sequence)?;
                    continue;
                }
                if chunk.is_empty() || chunk.len() as u64 > size - received {
                    return Err("Invalid file chunk length".into());
                }
                staged.write_all(chunk)?;
                checksum::update(&mut hasher, chunk);
                received += chunk.len() as u64;
                expected_sequence += 1;
                send_data_ack(&mut s, frame_id, sequence)?;
            }
            if checksum::finish(hasher) != expected_hash {
                return Err(format!("Checksum mismatch: {name}"));
            }
            staged.commit()?;
            if expected_sequence > 0 {
                previous.insert(frame_id, (name, expected_sequence - 1));
            }
        }
        loop {
            let end = tcp::recv(&mut s)?;
            if end.kind == Kind::End {
                break;
            }
            if end.kind == Kind::Data {
                if let Some((name, last_sequence)) = previous.get(&end.id) {
                    let mut p = end.payload.as_slice();
                    if getstr(&mut p)? == *name && p.len() >= 8 {
                        let sequence = u64::from_be_bytes(p[..8].try_into().unwrap());
                        if sequence <= *last_sequence {
                            send_data_ack(&mut s, end.id, sequence)?;
                            continue;
                        }
                    }
                }
            }
            return Err("Expected transfer end".into());
        }
        tcp::send(&mut s, Kind::Result, 0, vec![1])?;
    }
}

pub fn finish(s: &mut TcpStream) -> Result<(), String> {
    tcp::send(s, Kind::Goodbye, 0, vec![])?;
    let response = tcp::recv(s)?;
    if response.kind == Kind::GoodbyeAck {
        Ok(())
    } else {
        Err("Receiver did not acknowledge connection close".into())
    }
}

pub fn read_request(s: &mut TcpStream) -> Result<ClientRequest, String> {
    let hello = tcp::recv(s)?;
    if hello.kind != Kind::Hello {
        return Err("Expected HELLO".into());
    }
    if hello.payload.len() < 2 || hello.payload[0] != VERSION {
        return Err("Malformed HELLO version".into());
    }
    let mode = match hello.payload[1] {
        0 => TransferMode::Instant,
        1 => TransferMode::Continuous,
        _ => return Err("Unknown transfer mode".into()),
    };
    let mut cursor = &hello.payload[2..];
    let code = getstr(&mut cursor)?;
    if code.is_empty() {
        return Err("Transfer code required".into());
    }
    Ok(ClientRequest { code, mode })
}
pub fn reject_request(s: &mut TcpStream) -> Result<(), String> {
    reject_request_with_reason(s, "Request rejected")
}
pub fn reject_request_with_reason(s: &mut TcpStream, reason: &str) -> Result<(), String> {
    tcp::send(s, Kind::Reject, 0, reason.as_bytes().to_vec())
}

fn send_data_ack(stream: &mut TcpStream, id: u64, sequence: u64) -> Result<(), String> {
    tcp::send(stream, Kind::DataAck, id, sequence.to_be_bytes().to_vec())
}
fn send_data_nack(stream: &mut TcpStream, id: u64, expected: u64) -> Result<(), String> {
    tcp::send(stream, Kind::DataNack, id, expected.to_be_bytes().to_vec())
}

pub fn serve_connection(mut s: TcpStream, _code: String) -> Result<(), String> {
    let request = read_request(&mut s)?;
    if request.mode != TransferMode::Instant {
        reject_request_with_reason(&mut s, "Receiver requires single-transfer mode")?;
        return Err("Peer uses continuous mode".into());
    }
    accept_request(s)
}

// 在所有本机 IPv4 网卡上监听，供远端连接。
pub fn bind_listener(port: u16) -> Result<TcpListener, String> {
    bind_listener_at(SocketAddrV4::new(std::net::Ipv4Addr::UNSPECIFIED, port))
}

fn bind_listener_at(addr: SocketAddrV4) -> Result<TcpListener, String> {
    TcpListener::bind(addr).map_err(|e| format!("Cannot listen on {addr}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::{
        TransferProgress, accept_request, bind_listener, bind_listener_at, connect, finish,
        read_request, send_batch_with_progress, send_chunk_with_retry,
    };
    use crate::transport::tcp;
    use std::{
        fs,
        net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
        path::PathBuf,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };

    #[test]
    fn missing_chunk_ack_causes_same_sequence_to_be_retried() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let peer = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let first = tcp::recv(&mut stream).unwrap();
            assert_eq!(first.kind, crate::protocol::Kind::Data);
            std::thread::sleep(Duration::from_millis(1_200));
            let second = tcp::recv(&mut stream).unwrap();
            assert_eq!(second.kind, crate::protocol::Kind::Data);
            assert_eq!(first.id, second.id);
            assert_eq!(first.payload, second.payload);
            tcp::send(
                &mut stream,
                crate::protocol::Kind::DataAck,
                second.id,
                0u64.to_be_bytes().to_vec(),
            )
            .unwrap();
        });
        let mut stream = TcpStream::connect(address).unwrap();
        let mut reader = tcp::FrameReader::new();
        send_chunk_with_retry(&mut stream, &mut reader, 7, 0, b"test chunk".to_vec()).unwrap();
        peer.join().unwrap();
    }

    #[test]
    fn listener_binding_reports_a_port_conflict() {
        let listener = bind_listener_at("0.0.0.0:0".parse().unwrap()).unwrap();
        let address = listener.local_addr().unwrap();
        let addr = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, address.port());
        assert!(bind_listener_at(addr).is_err());
    }

    #[test]
    fn listener_uses_requested_port() {
        let reservation = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = reservation.local_addr().unwrap().port();
        drop(reservation);
        let listener = bind_listener(port).unwrap();
        assert_eq!(listener.local_addr().unwrap().port(), port);
        assert!(bind_listener(port).is_err());
    }

    #[test]
    fn continuous_receiver_rejects_single_mode_before_transfer() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, listener.local_addr().unwrap().port());
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let (events, _) = std::sync::mpsc::channel();
            crate::session::accept(stream, events)
        });

        let error = connect(addr, "CLIENT1").unwrap_err();
        assert!(error.contains("Receiver requires continuous mode"));
        assert!(server.join().unwrap().is_err());
    }
    #[test]
    fn local_file_transfer_completes_over_ephemeral_client_port() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = SocketAddrV4::new(Ipv4Addr::LOCALHOST, listener.local_addr().unwrap().port());
        let received_root = PathBuf::from("ufx_received");
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let file_name = format!("cli-test-{unique}.txt");
        let second_name = format!("cli-test-{unique}-large.bin");
        let received_file = received_root.join(&file_name);
        let received_second = received_root.join(&second_name);
        let source_file = std::env::temp_dir().join(&file_name);
        let source_second = std::env::temp_dir().join(&second_name);
        fs::write(&source_file, b"transfer regression test").unwrap();
        let large_data = (0..2_500_000).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        fs::write(&source_second, &large_data).unwrap();

        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let request = read_request(&mut stream).unwrap();
            assert_eq!(request.code, "CLIENT1");
            assert_eq!(request.mode, super::TransferMode::Instant);
            accept_request(stream)
        });
        let mut stream = connect(address, "CLIENT1").unwrap();
        assert_ne!(stream.local_addr().unwrap().port(), address.port());
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut updates = Vec::new();
        send_batch_with_progress(
            &mut stream,
            &[source_file.clone(), source_second.clone()],
            |event| updates.push(event),
            || {},
        )
        .unwrap();
        finish(&mut stream).unwrap();
        server.join().unwrap().unwrap();

        assert!(
            matches!(&updates[0], TransferProgress::Started(files) if files.len() == 2 && files[0].1 == 24 && files[1].1 == 2_500_000)
        );
        assert!(matches!(
            updates.last(),
            Some(TransferProgress::Completed { index: 1 })
        ));
        let large_updates: Vec<u64> = updates
            .iter()
            .filter_map(|event| match event {
                TransferProgress::Advanced { index: 1, bytes } => Some(*bytes),
                _ => None,
            })
            .collect();
        assert!(large_updates.len() > 1);
        assert!(large_updates.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(large_updates.last(), Some(&2_500_000));

        assert_eq!(
            fs::read(&received_file).unwrap(),
            b"transfer regression test"
        );
        assert_eq!(fs::read(&received_second).unwrap(), large_data);
        fs::remove_file(received_file).unwrap();
        fs::remove_file(received_second).unwrap();
        let _ = fs::remove_dir(received_root);
        fs::remove_file(source_file).unwrap();
        fs::remove_file(source_second).unwrap();
    }
}
