pub mod message;

pub const MAX_FRAME: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    Hello = 1,
    HelloAck = 2,
    Reject = 3,
    Begin = 4,
    Entry = 5,
    Accept = 6,
    Data = 7,
    End = 8,
    Result = 9,
    Goodbye = 10,
    GoodbyeAck = 11,
}

impl TryFrom<u8> for Kind {
    type Error = String;
    fn try_from(v: u8) -> Result<Self, String> {
        Ok(match v {
            1 => Self::Hello,
            2 => Self::HelloAck,
            3 => Self::Reject,
            4 => Self::Begin,
            5 => Self::Entry,
            6 => Self::Accept,
            7 => Self::Data,
            8 => Self::End,
            9 => Self::Result,
            10 => Self::Goodbye,
            11 => Self::GoodbyeAck,
            _ => return Err(format!("Unknown message type {v}")),
        })
    }
}

pub struct Frame {
    pub kind: Kind,
    pub id: u64,
    pub payload: Vec<u8>,
}
