use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT_TEMP: AtomicU64 = AtomicU64::new(1);

fn target_path(root: &Path, rel: &str) -> Result<PathBuf, String> {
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
    Ok(root.join(rel))
}

pub struct StagedFile {
    file: Option<File>,
    temp: PathBuf,
    target: PathBuf,
    committed: bool,
}

impl StagedFile {
    pub fn write_all(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.file
            .as_mut()
            .ok_or("Staged file is closed")?
            .write_all(bytes)
            .map_err(|e| e.to_string())
    }

    pub fn seal(&mut self) -> Result<(), String> {
        if let Some(mut file) = self.file.take() {
            file.flush().map_err(|e| e.to_string())?;
            file.sync_all().map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    pub fn commit(mut self) -> Result<(), String> {
        self.seal()?;
        #[cfg(windows)]
        if self.target.exists() {
            fs::remove_file(&self.target).map_err(|e| e.to_string())?;
        }
        fs::rename(&self.temp, &self.target).map_err(|e| e.to_string())?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        if !self.committed {
            self.file.take();
            let _ = fs::remove_file(&self.temp);
        }
    }
}

pub fn stage(root: &Path, rel: &str) -> Result<StagedFile, String> {
    let target = target_path(root, rel)?;
    if rel.ends_with('/') {
        return Err("Cannot stage a directory as a file".into());
    }
    let parent = target.parent().ok_or("Invalid destination path")?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    let file_name = target
        .file_name()
        .ok_or("Invalid destination path")?
        .to_string_lossy();
    for _ in 0..100 {
        let id = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let temp = parent.join(format!(".{file_name}.ufx-{id}.tmp"));
        match OpenOptions::new().write(true).create_new(true).open(&temp) {
            Ok(file) => {
                return Ok(StagedFile {
                    file: Some(file),
                    temp,
                    target,
                    committed: false,
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.to_string()),
        }
    }
    Err("Could not allocate a unique staging file".into())
}

pub fn create_dir(root: &Path, rel: &str) -> Result<(), String> {
    let target = target_path(root, rel)?;
    fs::create_dir_all(target).map_err(|e| e.to_string())
}
