use super::{Frame, Kind, MAX_FRAME, VERSION};
use std::io::{Read, Write};

// 不需要进度通知时使用的帧写入入口。
pub fn write<W: Write>(w: &mut W, f: &Frame) -> Result<(), String> {
    write_with_progress(w, f, |_| {})
}

// 线上头部布局：Magic(4) + version(1) + kind(1) + id(8) + length(4)。
// 所有整数均采用大端序；负载写调用最多按 64 KiB 分段。
pub fn write_with_progress<W: Write>(
    w: &mut W,
    f: &Frame,
    mut on_bytes: impl FnMut(usize),
) -> Result<(), String> {
    // 先检查负载上限，再写头部，避免发送双方对帧长度产生分歧。
    if f.payload.len() > MAX_FRAME {
        return Err("Frame too large".into());
    }
    w.write_all(b"UFXP")
        .and_then(|_| w.write_all(&[VERSION, f.kind as u8]))
        .and_then(|_| w.write_all(&f.id.to_be_bytes()))
        .and_then(|_| w.write_all(&(f.payload.len() as u32).to_be_bytes()))
        .map_err(|e| e.to_string())?;
    for chunk in f.payload.chunks(64 * 1024) {
        w.write_all(chunk).map_err(|e| e.to_string())?;
        on_bytes(chunk.len());
    }
    Ok(())
}

// TCP 是字节流，因此先精确读完固定头，再按长度精确读完负载。
pub fn read<R: Read>(r: &mut R) -> Result<Frame, String> {
    // 固定头长度已知，读取完成后才能安全解释其中的长度字段。
    let mut h = [0u8; 18];
    r.read_exact(&mut h).map_err(|e| e.to_string())?;
    if &h[..4] != b"UFXP" || h[4] != VERSION {
        return Err("Invalid protocol header/version".into());
    }
    let len = u32::from_be_bytes(h[14..18].try_into().unwrap()) as usize;
    if len > MAX_FRAME {
        return Err("Frame too large".into());
    }
    // 长度通过上限检查后再分配，并要求把整个负载读完整。
    let mut p = vec![0; len];
    r.read_exact(&mut p).map_err(|e| e.to_string())?;
    Ok(Frame {
        kind: Kind::try_from(h[5])?,
        id: u64::from_be_bytes(h[6..14].try_into().unwrap()),
        payload: p,
    })
}
