use crate::transfer::checksum;
use std::{
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
};

pub struct ManifestEntry {
    pub name: String,
    pub source: Option<PathBuf>,
    pub size: u64,
    pub hash: [u8; 32],
}

// 遍历输入并只保留清单元数据；普通文件内容通过流式读取计算摘要。
pub fn collect(paths: &[PathBuf]) -> Result<Vec<ManifestEntry>, String> {
    let mut out = Vec::new();
    for path in paths {
        let base = path
            .file_name()
            .ok_or("Invalid path")?
            .to_string_lossy()
            .to_string();
        walk(path, &base, &mut out)?;
    }
    Ok(out)
}

fn walk(path: &Path, rel: &str, out: &mut Vec<ManifestEntry>) -> Result<(), String> {
    let metadata = fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    if metadata.file_type().is_symlink() {
        return Err(format!("Symlinks are not supported: {}", path.display()));
    }
    if metadata.is_dir() {
        out.push(ManifestEntry {
            name: format!("{rel}/"),
            source: None,
            size: 0,
            hash: checksum::digest(&[]),
        });
        let mut children = fs::read_dir(path)
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        children.sort_by_key(|entry| entry.file_name());
        for child in children {
            walk(
                &child.path(),
                &format!("{rel}/{}", child.file_name().to_string_lossy()),
                out,
            )?;
        }
    } else {
        let mut file = File::open(path).map_err(|e| e.to_string())?;
        let mut hasher = checksum::hasher();
        let mut buffer = vec![0u8; 64 * 1024];
        loop {
            let count = file.read(&mut buffer).map_err(|e| e.to_string())?;
            if count == 0 {
                break;
            }
            checksum::update(&mut hasher, &buffer[..count]);
        }
        out.push(ManifestEntry {
            name: rel.to_owned(),
            source: Some(path.to_owned()),
            size: metadata.len(),
            hash: checksum::finish(hasher),
        });
    }
    Ok(())
}
