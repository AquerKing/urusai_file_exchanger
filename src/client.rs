use crate::{
    protocol::{Kind, MAX_FRAME},
    transfer::{checksum, reader, writer},
    transport::tcp,
};
use std::{
    net::{SocketAddrV4, TcpListener, TcpStream},
    path::Path,
};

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
    let mut payload = vec![1, mode as u8];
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

// 单次模式按“清单确认 -> 文件数据 -> End/Result”顺序传输。
pub fn send_batch_with_progress(
    s: &mut TcpStream,
    paths: &[std::path::PathBuf],
    mut progress: impl FnMut(TransferProgress),
    awaiting_result: impl FnOnce(),
) -> Result<(), String> {
    // 先收集条目以便发送完整清单和摘要；此处文件内容会进入内存。
    let entries = reader::collect(paths)?;
    progress(TransferProgress::Started(
        entries
            .iter()
            .map(|(name, data)| (name.clone(), data.len() as u64))
            .collect(),
    ));
    tcp::send(
        s,
        Kind::Begin,
        2,
        (entries.len() as u32).to_be_bytes().to_vec(),
    )?;
    for (n, (name, data)) in entries.iter().enumerate() {
        let mut payload = Vec::new();
        putstr(&mut payload, name);
        payload.extend((data.len() as u64).to_be_bytes());
        payload.extend(checksum::digest(data));
        tcp::send(s, Kind::Entry, n as u64 + 3, payload)?;
    }
    let response = tcp::recv(s)?;
    if response.kind != Kind::Accept {
        return Err("Receiver rejected transfer".into());
    }
    for (n, (name, data)) in entries.iter().enumerate() {
        let mut path_prefix = Vec::new();
        putstr(&mut path_prefix, name);
        let chunk_limit = MAX_FRAME
            .checked_sub(path_prefix.len() + 8)
            .ok_or("Path is too long for a data frame")?;
        if chunk_limit == 0 {
            return Err("Path is too long for a data frame".into());
        }

        // 每帧携带路径和偏移量，接收端据此校验并按顺序拼接文件块。
        let mut offset = 0usize;
        loop {
            let end = (offset + chunk_limit).min(data.len());
            let mut payload = Vec::with_capacity(path_prefix.len() + 8 + end - offset);
            payload.extend_from_slice(&path_prefix);
            payload.extend((offset as u64).to_be_bytes());
            payload.extend_from_slice(&data[offset..end]);
            let frame_start = offset;
            let frame_len = end - offset;
            let prefix_len = path_prefix.len() + 8;
            let mut written = 0usize;
            tcp::send_with_progress(s, Kind::Data, n as u64 + 3, payload, |written_now| {
                let before = written.saturating_sub(prefix_len).min(frame_len);
                written += written_now;
                let after = written.saturating_sub(prefix_len).min(frame_len);
                if after > before {
                    progress(TransferProgress::Advanced {
                        index: n,
                        bytes: (frame_start + after) as u64,
                    });
                }
            })?;
            offset = end;
            if offset == data.len() {
                break;
            }
        }
        progress(TransferProgress::Completed { index: n });
    }
    // End 表示数据已全部发出；最终成功以接收端校验后的 Result 为准。
    tcp::send(s, Kind::End, 0, vec![])?;
    awaiting_result();
    let f = tcp::recv(s)?;
    if f.kind == Kind::Result {
        Ok(())
    } else {
        Err("Transfer failed".into())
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
    if hello.payload.len() < 2 || hello.payload[0] != 1 {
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
// 单次接收端：接收清单，批准后接收数据、校验并写入磁盘。
pub fn accept_request(mut s: TcpStream) -> Result<(), String> {
    tcp::send(&mut s, Kind::HelloAck, 0, vec![1, 0])?;
    loop {
        let f = tcp::recv(&mut s)?;
        if f.kind == Kind::Goodbye {
            tcp::send(&mut s, Kind::GoodbyeAck, 0, vec![])?;
            return Ok(());
        }
        if f.kind != Kind::Begin {
            return Err("Expected transfer begin".into());
        }
        // Begin 负载只包含清单项数量，随后按数量读取 Entry。
        let count =
            u32::from_be_bytes(f.payload[..4].try_into().map_err(|_| "Bad manifest")?) as usize;
        // 暂存清单，收到全部 Entry 后再允许发送端开始传数据。
        let mut list = Vec::new();
        for _ in 0..count {
            let f = tcp::recv(&mut s)?;
            if f.kind != Kind::Entry {
                return Err("Expected manifest entry".into());
            }
            // Entry 按长度前缀解出路径，再读取固定长度的大小和 SHA-256。
            let mut c = f.payload.as_slice();
            let name = getstr(&mut c)?;
            let size = u64::from_be_bytes(c[..8].try_into().map_err(|_| "Bad size")?) as usize;
            let hash: [u8; 32] = c[8..40].try_into().map_err(|_| "Bad hash")?;
            list.push((name, size, hash))
        }
        tcp::send(&mut s, Kind::Accept, 0, vec![])?;
        let root = Path::new("ufx_received");
        for (index, (name, size, hash)) in list.into_iter().enumerate() {
            let mut data = Vec::with_capacity(size);
            loop {
                let frame = tcp::recv(&mut s)?;
                if frame.kind != Kind::Data || frame.id != index as u64 + 3 {
                    return Err("Expected file data frame".into());
                }
                let mut payload = frame.payload.as_slice();
                let got = getstr(&mut payload)?;
                if got != name || payload.len() < 8 {
                    return Err("File data mismatch".into());
                }
                let offset = u64::from_be_bytes(payload[..8].try_into().unwrap()) as usize;
                let chunk = &payload[8..];
                if offset != data.len() || chunk.len() > size - data.len() {
                    return Err("Invalid file data offset or length".into());
                }
                if chunk.is_empty() && size != 0 {
                    return Err("Empty file data chunk".into());
                }
                data.extend_from_slice(chunk);
                if data.len() == size {
                    break;
                }
            }
            // 校验内容摘要后才落盘，避免把不完整或损坏的数据当作成功文件。
            if checksum::digest(&data) != hash {
                return Err("Checksum mismatch".into());
            }
            writer::write(root, &name, &data)?
        }
        let end = tcp::recv(&mut s)?;
        if end.kind != Kind::End {
            return Err("Expected transfer end".into());
        }
        tcp::send(&mut s, Kind::Result, 0, vec![1])?
    }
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
        read_request, send_batch_with_progress,
    };
    use std::{
        fs,
        net::{Ipv4Addr, SocketAddrV4, TcpListener},
        path::PathBuf,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };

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
