use crate::protocol::{Frame, Kind, message};
use std::net::TcpStream;

// TCP 适配层只负责把协议帧读写绑定到 TcpStream。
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

// 发送负载时向上层回报已写入字节数，用于单次模式进度显示。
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

// 从流中解析下一条完整 UFXP 帧。
pub fn recv(s: &mut TcpStream) -> Result<Frame, String> {
    message::read(s)
}
