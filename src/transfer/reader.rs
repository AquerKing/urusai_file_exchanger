use std::{
    fs,
    path::{Path, PathBuf},
};

// 将文件和目录统一整理成相对路径与完整文件内容的条目列表。
// 当前实现会把普通文件整体读入内存。
pub fn collect(paths: &[PathBuf]) -> Result<Vec<(String, Vec<u8>)>, String> {
    // 每个输入路径从自身文件名开始构造接收端相对路径。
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

// 递归遍历目录；排序使清单顺序稳定，并拒绝符号链接。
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
        // 排序让目录清单在重复运行时保持稳定顺序。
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
