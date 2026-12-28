//! JSON Lines entries consumable by foottrace.readStoredRecord.
use crate::{Bundle, Error, Result, State};
use serde_json::{Value, json};
use std::{
    fs::{File, OpenOptions},
    io::Write,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

pub trait Sink: Send + Sync {
    fn write(&self, entry: &Value) -> Result<()>;
    fn flush(&self) -> Result<()> {
        Ok(())
    }
}
#[derive(Default, Clone)]
pub struct MemorySink(Arc<Mutex<Vec<Value>>>);
impl MemorySink {
    pub fn entries(&self) -> Vec<Value> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}
impl Sink for MemorySink {
    fn write(&self, entry: &Value) -> Result<()> {
        self.0
            .lock()
            .map_err(|_| Error("memory sink poisoned".into()))?
            .push(entry.clone());
        Ok(())
    }
}

pub struct FileSink {
    file: Mutex<(File, usize)>,
    max_bytes: usize,
    max_entry: usize,
}
impl FileSink {
    /// Create a new file without modifying an existing recording.
    pub fn create(path: impl AsRef<Path>, max_bytes: usize, max_entry: usize) -> Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(|e| Error(e.to_string()))?;
        Ok(Self {
            file: Mutex::new((file, 0)),
            max_bytes,
            max_entry,
        })
    }
}
impl Sink for FileSink {
    fn write(&self, entry: &Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(entry).map_err(|e| Error(e.to_string()))?;
        bytes.push(b'\n');
        let mut guard = self
            .file
            .lock()
            .map_err(|_| Error("file sink poisoned".into()))?;
        if bytes.len() > self.max_entry || guard.1.saturating_add(bytes.len()) > self.max_bytes {
            return Err(Error("record sink capacity exceeded".into()));
        }
        guard
            .0
            .write_all(&bytes)
            .map_err(|e| Error(e.to_string()))?;
        guard.1 += bytes.len();
        Ok(())
    }
    fn flush(&self) -> Result<()> {
        self.file
            .lock()
            .map_err(|_| Error("file sink poisoned".into()))?
            .0
            .sync_data()
            .map_err(|e| Error(e.to_string()))
    }
}
fn timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
static NEXT: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn identity() -> String {
    format!(
        "{}-{}-{}",
        timestamp(),
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}
#[derive(Clone)]
pub(crate) struct Log {
    pub(crate) refusal: crate::refusal::Refusal,
    pub(crate) progress: Option<crate::stop::Slot>,
    pub(crate) branch: Option<Arc<crate::stop::Branch>>,
    sink: Arc<dyn Sink>,
    pub(crate) run_id: String,
    path: Vec<String>,
    count: Arc<AtomicUsize>,
}
impl Log {
    pub fn new(sink: Arc<dyn Sink>) -> Self {
        Self {
            sink,
            refusal: Default::default(),
            branch: None,
            progress: None,
            run_id: identity(),
            path: vec![],
            count: Arc::default(),
        }
    }
    pub fn child(&self, mount: &str, progress: Option<crate::stop::Slot>) -> Self {
        let mut path = self.path.clone();
        path.push(mount.to_owned());
        Self {
            sink: self.sink.clone(),
            refusal: self.refusal.clone(),
            branch: self.branch.clone(),
            progress,
            run_id: self.run_id.clone(),
            path,
            count: Arc::default(),
        }
    }
    fn write(&self, mut entry: Value) -> Result<()> {
        entry["at"] = json!(timestamp());
        entry["address"] = json!({"logRunId":self.run_id,"drillPath":self.path});
        self.sink.write(&entry)
    }
    fn publish(&self, f: impl FnOnce() -> Result<()>) -> Result<()> {
        match &self.branch {
            Some(branch) => branch.publish(f)?,
            None => f(),
        }
    }
    fn register(&self, opened: bool) {
        // Every enclosing coordinator can seal this log. Retain only
        // ancestor permits so no group owns a cycle back to itself.
        let mut log = self.clone();
        while let Some(owner) = log.branch.take() {
            log.branch = owner.parent();
            if opened {
                owner.opened(&self.path, &log)
            } else {
                owner.closed(&self.path)
            }
        }
    }
    pub fn open(&self, state: &State, sub: Option<&str>) -> Result<()> {
        let meta = if let Some(id) = sub {
            json!({"subflowId":id})
        } else {
            json!({"runId":self.run_id})
        };
        self.publish(|| {
            self.write(json!({"kind":"opened","initialState":state,"meta":meta}))?;
            self.register(true);
            Ok(())
        })
    }
    pub fn commit(&self, b: &Bundle) -> Result<()> {
        self.publish(|| self.append(b))
    }
    fn append(&self, b: &Bundle) -> Result<()> {
        let mut bundle = json!(b);
        bundle["idx"] = json!(self.count.load(Ordering::Relaxed));
        self.write(json!({"kind":"commit","bundle":bundle}))?;
        self.count.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    pub fn note(&self, kind: &str, data: Value) -> Result<()> {
        self.publish(|| self.write(json!({"kind":"note","note":kind,"data":data})))
    }
    pub fn close(&self, outcome: &str) -> Result<()> {
        // A fail-fast worker may have mirrored tentative writes. Never flush
        // those as a failed branch after an explicit refusal.
        let outcome = if self.refusal.first().is_some() {
            if self.refusal.close_failure().is_some() {
                "failed"
            } else {
                "paused"
            }
        } else {
            outcome
        };
        // A stopped worker can be denied publication after the coordinator
        // sealed its log. Only an admitted close can report a storage failure.
        self.publish(|| {
            self.write_close(outcome)
                .inspect_err(|error| self.refusal.close_failed(error))
        })
    }
    fn write_close(&self, outcome: &str) -> Result<()> {
        if outcome == "failed"
            && self.refusal.first().is_none()
            && let Some(slot) = &self.progress
        {
            let bundle = slot
                .lock()
                .unwrap()
                .pending
                .as_ref()
                .and_then(|p| p.bundle.clone());
            if let Some(b) = bundle {
                self.append(&b)?;
            }
        }
        self.write(
            json!({"kind":"closed","commits":self.count.load(Ordering::Relaxed),"outcome":outcome}),
        )?;
        self.register(false);
        if self.path.is_empty() {
            self.sink.flush()?
        }
        Ok(())
    }
}
