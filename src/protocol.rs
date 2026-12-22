// 帧的线上字节编解码实现；Frame 本身只保存解析后的逻辑字段。
pub mod message;

// 限制单帧负载，防止根据不可信长度字段分配过大内存。
pub const MAX_FRAME: usize = 1024 * 1024;
pub const VERSION: u8 = 2;

// 消息编号写入帧头的 Kind 字节，编号属于协议的一部分。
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
    DataAck = 12,
    DataNack = 13,
}

// 解析网络收到的消息编号；未知编号直接作为协议错误返回。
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
            12 => Self::DataAck,
            13 => Self::DataNack,
            _ => return Err(format!("Unknown message type {v}")),
        })
    }
}

// 内存中的帧表示；固定帧头字段由 message 模块在读写时编码。
pub struct Frame {
    pub kind: Kind,
    pub id: u64,
    pub payload: Vec<u8>,
}
