use std::{
    fs,
    path::{Path, PathBuf},
};

pub fn collect(paths: &[PathBuf]) -> Result<Vec<(String, Vec<u8>)>, String> {
    let mut out = Vec::new();
    for p in paths {
        let base = p
            .file_name()
            .ok_or("Invalid path")?
            .to_string_lossy()
            .to_string();
        walk(p, &base, &mut out)?
    }
    Ok(out)
}

fn walk(p: &Path, rel: &str, out: &mut Vec<(String, Vec<u8>)>) -> Result<(), String> {
    let m = fs::symlink_metadata(p).map_err(|e| e.to_string())?;
    if m.file_type().is_symlink() {
        return Err(format!("Symlinks are not supported: {}", p.display()));
    }
    if m.is_dir() {
        out.push((format!("{rel}/"), Vec::new()));
        let mut entries = fs::read_dir(p)
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        entries.sort_by_key(|e| e.file_name());
        for e in entries {
            walk(
                &e.path(),
                &format!("{rel}/{}", e.file_name().to_string_lossy()),
                out,
            )?
        }
    } else {
        out.push((rel.to_owned(), fs::read(p).map_err(|e| e.to_string())?))
    }
    Ok(())
}
