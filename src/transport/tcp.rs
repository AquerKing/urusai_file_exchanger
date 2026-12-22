use crate::protocol::{Frame, Kind, MAX_FRAME, VERSION, message};
use std::{
    io::{self, Cursor, Read},
    net::TcpStream,
    time::Duration,
};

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

pub fn recv(s: &mut TcpStream) -> Result<Frame, String> {
    message::read(s)
}

// 超时读取会保留未读完整帧的字节，后续重试不会丢失帧头或负载前缀。
pub struct FrameReader {
    buffered: Vec<u8>,
}
impl FrameReader {
    pub fn new() -> Self {
        Self {
            buffered: Vec::new(),
        }
    }

    pub fn recv_timeout(
        &mut self,
        stream: &mut TcpStream,
        timeout: Duration,
    ) -> Result<Option<Frame>, String> {
        stream
            .set_read_timeout(Some(timeout))
            .map_err(|e| e.to_string())?;
        let result = self.read_one(stream);
        let reset = stream.set_read_timeout(None).map_err(|e| e.to_string());
        match (result, reset) {
            (Err(error), _) => Err(error),
            (Ok(frame), Ok(())) => Ok(frame),
            (Ok(_), Err(error)) => Err(error),
        }
    }

    fn read_one(&mut self, stream: &mut TcpStream) -> Result<Option<Frame>, String> {
        let mut block = [0u8; 16 * 1024];
        loop {
            if self.buffered.len() >= 18 {
                if &self.buffered[..4] != b"UFXP" || self.buffered[4] != VERSION {
                    return Err("Invalid protocol header/version".into());
                }
                let length = u32::from_be_bytes(self.buffered[14..18].try_into().unwrap()) as usize;
                if length > MAX_FRAME {
                    return Err("Frame too large".into());
                }
                let total = 18 + length;
                if self.buffered.len() >= total {
                    let frame = message::read(&mut Cursor::new(&self.buffered[..total]))?;
                    self.buffered.drain(..total);
                    return Ok(Some(frame));
                }
            }
            match stream.read(&mut block) {
                Ok(0) => return Err("Connection closed while reading frame".into()),
                Ok(count) => self.buffered.extend_from_slice(&block[..count]),
                Err(error)
                    if error.kind() == io::ErrorKind::WouldBlock
                        || error.kind() == io::ErrorKind::TimedOut =>
                {
                    return Ok(None);
                }
                Err(error) => return Err(error.to_string()),
            }
        }
    }
}
