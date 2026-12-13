use crate::{
    protocol::Kind,
    transfer::{checksum, reader, writer},
    transport::tcp,
};
use std::{
    net::{SocketAddrV4, TcpListener, TcpStream},
    path::Path,
};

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

pub fn connect(addr: SocketAddrV4, code: &str) -> Result<TcpStream, String> {
    connect_with_approval(addr, code, || {})
}

pub fn connect_with_approval(
    addr: SocketAddrV4,
    code: &str,
    waiting: impl FnOnce(),
) -> Result<TcpStream, String> {
    let mut s = TcpStream::connect(addr).map_err(|e| e.to_string())?;
    let mut p = vec![1, 0];
    putstr(&mut p, code);
    tcp::send(&mut s, Kind::Hello, 1, p)?;
    waiting();
    let f = tcp::recv(&mut s)?;
    if f.kind != Kind::HelloAck {
        return Err(String::from_utf8_lossy(&f.payload).into_owned());
    }
    Ok(s)
}

pub fn send_batch(s: &mut TcpStream, paths: &[std::path::PathBuf]) -> Result<(), String> {
    send_batch_with_progress(s, paths, |_| {}, || {})
}

pub enum TransferProgress {
    Started(Vec<(String, u64)>),
    Advanced { index: usize, bytes: u64 },
    Completed { index: usize },
}

pub fn send_batch_with_progress(
    s: &mut TcpStream,
    paths: &[std::path::PathBuf],
    mut progress: impl FnMut(TransferProgress),
    awaiting_result: impl FnOnce(),
) -> Result<(), String> {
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
        let mut p = Vec::new();
        putstr(&mut p, name);
        p.extend((data.len() as u64).to_be_bytes());
        p.extend(checksum::digest(data));
        tcp::send(s, Kind::Entry, n as u64 + 3, p)?
    }
    let f = tcp::recv(s)?;
    if f.kind != Kind::Accept {
        return Err("Receiver rejected transfer".into());
    }
    for (n, (name, data)) in entries.iter().enumerate() {
        let mut p = Vec::new();
        putstr(&mut p, name);
        let prefix = p.len();
        p.extend(data);
        let mut written = 0usize;
        tcp::send_with_progress(s, Kind::Data, n as u64 + 3, p, |chunk| {
            let before = written.saturating_sub(prefix).min(data.len());
            written += chunk;
            let after = written.saturating_sub(prefix).min(data.len());
            if after != before {
                progress(TransferProgress::Advanced {
                    index: n,
                    bytes: after as u64,
                });
            }
        })?;
        progress(TransferProgress::Completed { index: n });
    }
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

pub fn read_request(s: &mut TcpStream) -> Result<String, String> {
    let h = tcp::recv(s)?;
    if h.kind != Kind::Hello {
        return Err("Expected HELLO".into());
    }
    if h.payload.len() < 2 {
        return Err("Malformed HELLO".into());
    }
    let mut cur = &h.payload[2..];
    let peer = getstr(&mut cur)?;
    if peer.is_empty() {
        return Err("Transfer code required".into());
    }
    Ok(peer)
}

pub fn reject_request(s: &mut TcpStream) -> Result<(), String> {
    tcp::send(s, Kind::Reject, 0, b"Request rejected".to_vec())
}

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
        let count =
            u32::from_be_bytes(f.payload[..4].try_into().map_err(|_| "Bad manifest")?) as usize;
        let mut list = Vec::new();
        for _ in 0..count {
            let f = tcp::recv(&mut s)?;
            if f.kind != Kind::Entry {
                return Err("Expected manifest entry".into());
            }
            let mut c = f.payload.as_slice();
            let name = getstr(&mut c)?;
            let size = u64::from_be_bytes(c[..8].try_into().map_err(|_| "Bad size")?) as usize;
            let hash: [u8; 32] = c[8..40].try_into().map_err(|_| "Bad hash")?;
            list.push((name, size, hash))
        }
        tcp::send(&mut s, Kind::Accept, 0, vec![])?;
        let root = Path::new("ufx_received");
        for (name, size, hash) in list {
            let f = tcp::recv(&mut s)?;
            let mut c = f.payload.as_slice();
            let got = getstr(&mut c)?;
            if got != name || c.len() != size {
                return Err("File data mismatch".into());
            }
            if checksum::digest(c) != hash {
                return Err("Checksum mismatch".into());
            }
            writer::write(root, &name, c)?
        }
        let end = tcp::recv(&mut s)?;
        if end.kind != Kind::End {
            return Err("Expected transfer end".into());
        }
        tcp::send(&mut s, Kind::Result, 0, vec![1])?
    }
}

pub fn serve_connection(mut s: TcpStream, _code: String) -> Result<(), String> {
    read_request(&mut s)?;
    accept_request(s)
}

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
        fs::write(&source_second, vec![42u8; 180_000]).unwrap();

        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            assert_eq!(read_request(&mut stream).unwrap(), "CLIENT1");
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
            matches!(&updates[0], TransferProgress::Started(files) if files.len() == 2 && files[0].1 == 24 && files[1].1 == 180_000)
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
        assert_eq!(large_updates.last(), Some(&180_000));

        assert_eq!(
            fs::read(&received_file).unwrap(),
            b"transfer regression test"
        );
        assert_eq!(fs::read(&received_second).unwrap(), vec![42u8; 180_000]);
        fs::remove_file(received_file).unwrap();
        fs::remove_file(received_second).unwrap();
        let _ = fs::remove_dir(received_root);
        fs::remove_file(source_file).unwrap();
        fs::remove_file(source_second).unwrap();
    }
}
