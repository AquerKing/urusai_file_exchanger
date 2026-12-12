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

pub fn recv(s: &mut TcpStream) -> Result<Frame, String> {
    message::read(s)
}
