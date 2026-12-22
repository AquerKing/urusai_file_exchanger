use sha2::{Digest, Sha256};

// SHA-256 用于接收端检查内容完整性，不负责加密传输。
pub fn digest(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}
