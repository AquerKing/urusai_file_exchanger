use super::{Frame, Kind, MAX_FRAME};
use std::io::{Read, Write};

pub fn write<W: Write>(w: &mut W, f: &Frame) -> Result<(), String> {
    write_with_progress(w, f, |_| {})
}

pub fn write_with_progress<W: Write>(
    w: &mut W,
    f: &Frame,
    mut on_bytes: impl FnMut(usize),
) -> Result<(), String> {
    if f.payload.len() > MAX_FRAME {
        return Err("Frame too large".into());
    }
    w.write_all(b"UFXP")
        .and_then(|_| w.write_all(&[1, f.kind as u8]))
        .and_then(|_| w.write_all(&f.id.to_be_bytes()))
        .and_then(|_| w.write_all(&(f.payload.len() as u32).to_be_bytes()))
        .map_err(|e| e.to_string())?;
    for chunk in f.payload.chunks(64 * 1024) {
        w.write_all(chunk).map_err(|e| e.to_string())?;
        on_bytes(chunk.len());
    }
    Ok(())
}

pub fn read<R: Read>(r: &mut R) -> Result<Frame, String> {
    let mut h = [0u8; 18];
    r.read_exact(&mut h).map_err(|e| e.to_string())?;
    if &h[..4] != b"UFXP" || h[4] != 1 {
        return Err("Invalid protocol header/version".into());
    }
    let len = u32::from_be_bytes(h[14..18].try_into().unwrap()) as usize;
    if len > MAX_FRAME {
        return Err("Frame too large".into());
    }
    let mut p = vec![0; len];
    r.read_exact(&mut p).map_err(|e| e.to_string())?;
    Ok(Frame {
        kind: Kind::try_from(h[5])?,
        id: u64::from_be_bytes(h[6..14].try_into().unwrap()),
        payload: p,
    })
}
