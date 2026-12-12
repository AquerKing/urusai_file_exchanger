use std::{
    fs,
    path::{Path, PathBuf},
};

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
    let target: PathBuf = root.join(rel);
    if rel.as_os_str().to_string_lossy().ends_with('/') {
        fs::create_dir_all(&target).map_err(|e| e.to_string())?
    } else {
        if let Some(p) = target.parent() {
            fs::create_dir_all(p).map_err(|e| e.to_string())?
        }
        fs::write(target, data).map_err(|e| e.to_string())?
    }
    Ok(())
}
