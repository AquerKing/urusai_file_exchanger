use sha2::{Digest, Sha256};

pub type Hasher = Sha256;
pub fn hasher() -> Hasher {
    Sha256::new()
}
pub fn update(hasher: &mut Hasher, data: &[u8]) {
    hasher.update(data);
}
pub fn finish(hasher: Hasher) -> [u8; 32] {
    hasher.finalize().into()
}
pub fn digest(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}
