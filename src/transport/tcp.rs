use crate::protocol::{Frame, Kind, message};
use std::net::TcpStream;

pub fn send(s: &mut TcpStream, k: Kind, id: u64, p: Vec<u8>) -> Result<(), String> {
    message::write(
        s,
        &Frame {
            kind: k,
            id,
            payload: p,
        },
    )
}

pub fn send_with_progress(
    s: &mut TcpStream,
    k: Kind,
    id: u64,
    p: Vec<u8>,
    on_bytes: impl FnMut(usize),
) -> Result<(), String> {
    message::write_with_progress(
        s,
        &Frame {
            kind: k,
            id,
            payload: p,
        },
        on_bytes,
    )
}

pub fn recv(s: &mut TcpStream) -> Result<Frame, String> {
    message::read(s)
}
