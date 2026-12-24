//! One trusted checkpoint slot per workflow instance. Single writer.
use crate::{Checkpoint, Error, FailureKind, Result};
use std::{
    fs,
    io::{self, Write},
    path::PathBuf,
};

/// A store must keep the previous checkpoint readable if replacement fails.
/// Use a separate slot for each run. Publication is a host decision.
pub trait CheckpointStore {
    fn save(&mut self, point: &Checkpoint) -> Result<()>;
    fn load(&self) -> Result<Option<Checkpoint>>;
}

#[derive(Default)]
pub struct MemoryStore(Option<Vec<u8>>);
impl CheckpointStore for MemoryStore {
    fn save(&mut self, point: &Checkpoint) -> Result<()> {
        point.verify()?;
        self.0 = Some(point.save()?);
        Ok(())
    }
    fn load(&self) -> Result<Option<Checkpoint>> {
        self.0.as_deref().map(Checkpoint::load).transpose()
    }
}

/// Replace a single file in a trusted host directory. The previous version
/// remains until the file is synced and renamed. No power-loss guarantee.
pub struct FileStore(PathBuf);
impl FileStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self(path.into())
    }
}
fn storage(e: io::Error) -> Error {
    Error::new(FailureKind::Storage, e.to_string())
}
impl CheckpointStore for FileStore {
    fn save(&mut self, point: &Checkpoint) -> Result<()> {
        point.verify()?;
        let bytes = point.save()?;
        if self.0.file_name().is_none() {
            return Err(super::invalid("expected a checkpoint file"));
        }
        let temp = self
            .0
            .with_file_name(format!(".footprint-{}.part", crate::sinks::identity()));
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temp).map_err(storage)?;
        let write = file.write_all(&bytes).and_then(|()| file.sync_all());
        drop(file);
        if let Err(e) = write.and_then(|()| fs::rename(&temp, &self.0)) {
            let _ = fs::remove_file(&temp);
            return Err(storage(e));
        }
        Ok(())
    }
    fn load(&self) -> Result<Option<Checkpoint>> {
        match fs::read(&self.0) {
            Ok(data) => Checkpoint::load(&data).map(Some),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(storage(e)),
        }
    }
}
