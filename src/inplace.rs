use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::AqError;

/// Atomically replaces the contents of `path`, writing through a symlink to its target.
#[cfg(feature = "starlark")]
pub fn write_atomic(path: &Path, contents: &[u8]) -> Result<(), AqError> {
    StagedWrite::new(path, contents)?.commit()
}

/// A fully written and synced temporary file that replaces its target on `commit`.
///
/// Dropping a staged write without committing removes the temporary file and leaves the
/// target untouched, so callers can stage several files and commit them only once every
/// stage has succeeded.
pub struct StagedWrite {
    target: PathBuf,
    temp_path: PathBuf,
    committed: bool,
}

impl StagedWrite {
    pub fn new(path: &Path, contents: &[u8]) -> Result<Self, AqError> {
        let target = resolve_symlink_target(path)?;
        let permissions = match fs::metadata(&target) {
            Ok(metadata) => Some(metadata.permissions()),
            Err(error) if error.kind() == ErrorKind::NotFound => None,
            Err(error) => return Err(AqError::io(Some(target), error)),
        };
        let temp_path = unique_temp_path(parent_directory(&target), &target)?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
            .map_err(|error| AqError::io(Some(temp_path.clone()), error))?;
        let staged = Self {
            target,
            temp_path,
            committed: false,
        };

        let io_error = |error| AqError::io(Some(staged.temp_path.clone()), error);
        if let Some(permissions) = permissions {
            file.set_permissions(permissions).map_err(io_error)?;
        }
        file.write_all(contents).map_err(io_error)?;
        file.sync_all().map_err(io_error)?;
        Ok(staged)
    }

    pub fn commit(mut self) -> Result<(), AqError> {
        fs::rename(&self.temp_path, &self.target)
            .map_err(|error| AqError::io(Some(self.target.clone()), error))?;
        self.committed = true;
        sync_parent_directory(parent_directory(&self.target))
    }
}

impl Drop for StagedWrite {
    fn drop(&mut self) {
        if !self.committed {
            let _ = fs::remove_file(&self.temp_path);
        }
    }
}

fn resolve_symlink_target(path: &Path) -> Result<PathBuf, AqError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            fs::canonicalize(path).map_err(|error| AqError::io(Some(path.to_path_buf()), error))
        }
        Ok(_) => Ok(path.to_path_buf()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(path.to_path_buf()),
        Err(error) => Err(AqError::io(Some(path.to_path_buf()), error)),
    }
}

fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn unique_temp_path(parent: &Path, path: &Path) -> Result<PathBuf, AqError> {
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| AqError::message(format!("cannot rewrite path {:?}", path)))?;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| AqError::message(format!("system clock error: {error}")))?
        .as_nanos();
    let pid = std::process::id();

    for attempt in 0..128_u32 {
        let candidate = parent.join(format!(".{file_name}.aq-tmp-{pid}-{nanos}-{attempt}"));
        if !candidate.exists() {
            return Ok(candidate);
        }
    }

    Err(AqError::message(format!(
        "failed to allocate temporary path for {:?}",
        path
    )))
}

fn sync_parent_directory(parent: &Path) -> Result<(), AqError> {
    #[cfg(unix)]
    {
        let directory = std::fs::File::open(parent)
            .map_err(|error| AqError::io(Some(parent.to_path_buf()), error))?;
        directory
            .sync_all()
            .map_err(|error| AqError::io(Some(parent.to_path_buf()), error))?;
    }

    #[cfg(not(unix))]
    {
        let _ = parent;
    }

    Ok(())
}
