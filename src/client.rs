use crate::{
    protocol::Kind,
    transfer::{checksum, reader, writer},
    transport::tcp,
};
use std::{
    io::{Read, Write},
    net::{SocketAddrV4, TcpStream},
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
    let mut s = TcpStream::connect(addr).map_err(|e| e.to_string())?;
    let mut p = vec![1, 0];
    putstr(&mut p, code);
    tcp::send(&mut s, Kind::Hello, 1, p)?;
    let f = tcp::recv(&mut s)?;
    if f.kind != Kind::HelloAck {
        return Err(String::from_utf8_lossy(&f.payload).into_owned());
    }
    Ok(s)
}

pub fn send_batch(s: &mut TcpStream, paths: &[std::path::PathBuf]) -> Result<(), String> {
    let entries = reader::collect(paths)?;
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
        p.extend(data);
        tcp::send(s, Kind::Data, n as u64 + 3, p)?
    }
    tcp::send(s, Kind::End, 0, vec![])?;
    let f = tcp::recv(s)?;
    if f.kind == Kind::Result {
        Ok(())
    } else {
        Err("Transfer failed".into())
    }
}

pub fn serve_connection(mut s: TcpStream, code: String) -> Result<(), String> {
    let h = tcp::recv(&mut s)?;
    if h.kind != Kind::Hello {
        return Err("Expected HELLO".into());
    }
    let mut cur = &h.payload[2..];
    let peer = getstr(&mut cur)?;
    if peer.is_empty() {
        return tcp::send(&mut s, Kind::Reject, 0, b"Transfer code required".to_vec());
    }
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

pub fn listen_loop(code: String) -> Result<(), String> {
    let l = std::net::TcpListener::bind("0.0.0.0:8090").map_err(|e| e.to_string())?;
    for stream in l.incoming() {
        match stream {
            Ok(s) => {
                let c = code.clone();
                std::thread::spawn(move || {
                    if let Err(e) = serve_connection(s, c) {
                        eprintln!("Peer: {e}");
                    }
                });
            }
            Err(e) => eprintln!("Accept: {e}"),
        }
    }
    Ok(())
}
