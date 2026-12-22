use std::{
    fs,
    path::{Path, PathBuf},
};

// 将相对路径映射到接收根目录；拒绝绝对路径和目录向上跳转。
pub fn write(root: &Path, rel: &str, data: &[u8]) -> Result<(), String> {
    let rel = Path::new(rel);
    if rel.is_absolute()
        || rel.components().any(|c| {
            matches!(
                c,
                std::path::Component::ParentDir
                    | std::path::Component::RootDir
                    | std::path::Component::Prefix(_)
            )
        })
    {
        return Err("Unsafe received path".into());
    }
    // 路径通过组件检查后才拼接到接收根目录。
    let target: PathBuf = root.join(rel);
    if rel.as_os_str().to_string_lossy().ends_with('/') {
        fs::create_dir_all(&target).map_err(|e| e.to_string())?
    } else {
        // 先创建父目录，再写入文件内容。
        if let Some(p) = target.parent() {
            fs::create_dir_all(p).map_err(|e| e.to_string())?
        }
        fs::write(target, data).map_err(|e| e.to_string())?
    }
    Ok(())
}
