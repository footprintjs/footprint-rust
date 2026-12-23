//! L04 private test host. One trusted directory per run. Immutable payloads,
//! one replaceable head and exclusive claim files. No power-loss guarantee.
mod patch;

use serde::{Deserialize, Serialize};
use std::{
    collections::hash_map::DefaultHasher,
    fs::{self, File},
    hash::Hasher,
    io::{Read, Write},
    path::{Path, PathBuf},
};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const MAX: usize = 64 * 1024 * 1024;
const VERSION: u8 = 1;

fn check(ok: bool) -> Result<()> {
    ok.then_some(())
        .ok_or_else(|| "invalid L04 save or claim".into())
}

// Checks accidental damage within this build. Only export ordinary JSON
// between Rust versions. The engine still checks its own checkpoint.
fn sum(bytes: &[u8]) -> u64 {
    let mut h = DefaultHasher::new();
    h.write(bytes);
    h.finish()
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct Image {
    seq: u64,
    len: usize,
    sum: u64,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct Head {
    version: u8,
    run: u64,
    base: Image,
    target: Image,
    stored: usize,
    stored_sum: u64,
}

#[derive(Default, Serialize, Debug)]
pub struct Stats {
    pub written: u64,
    pub read: u64,
    pub bases: usize,
    pub updates: usize,
    pub retained: usize,
    pub peak_retained: usize,
}

// A non-cloneable capability. The bytes read while answering this question
// may be used to prepare the very next save, then the lease is consumed.
pub struct Lease {
    run: u64,
    seq: u64,
    base: Option<(Image, Vec<u8>)>,
}

pub struct Store {
    dir: PathBuf,
    run: u64,
    incremental: bool,
    pub stats: Stats,
}

impl Store {
    pub fn open(dir: &Path, run: u64, incremental: bool) -> Self {
        Self {
            dir: dir.to_owned(),
            run,
            incremental,
            stats: Stats::default(),
        }
    }

    pub fn begin(&self) -> Result<Lease> {
        fs::create_dir(&self.dir)?;
        Ok(Lease {
            run: self.run,
            seq: 0,
            base: None,
        })
    }

    fn object(&self, seq: u64) -> PathBuf {
        self.dir.join(format!("{}-{seq}.bin", self.run))
    }

    fn write_new(&mut self, path: &Path, data: &[u8]) -> Result<()> {
        File::create_new(path)?.write_all(data)?;
        self.stats.written += data.len() as u64;
        Ok(())
    }

    fn read_file(&mut self, path: &Path, len: usize, out: &mut Vec<u8>) -> Result<()> {
        let mut file = File::open(path)?;
        check(len <= MAX && file.metadata()?.len() == len as u64)?;
        out.resize(len, 0);
        file.read_exact(out)?;
        self.stats.read += len as u64;
        Ok(())
    }

    fn head(&mut self, seq: u64) -> Result<Head> {
        let path = self.dir.join("head");
        let len = usize::try_from(path.metadata()?.len())?;
        check(len <= 2048)?;
        let mut data = Vec::new();
        self.read_file(&path, len, &mut data)?;
        let h: Head = serde_json::from_slice(&data)?;
        check(
            h.version == VERSION
                && h.run == self.run
                && h.target.seq == seq
                && h.base.seq > 0
                && h.base.seq <= seq
                && (1..=MAX).contains(&h.target.len)
                && (1..=MAX).contains(&h.base.len)
                && (1..=h.target.len).contains(&h.stored),
        )?;
        if h.base.seq == seq {
            check(
                h.base.len == h.target.len
                    && h.base.sum == h.target.sum
                    && h.stored == h.target.len
                    && h.stored_sum == h.target.sum,
            )?;
        }
        Ok(h)
    }

    pub fn save(&mut self, lease: Lease, bytes: &[u8]) -> Result<u64> {
        check(self.run == lease.run && (1..=MAX).contains(&bytes.len()))?;
        let old = if lease.seq == 0 {
            check(!self.dir.join("head").try_exists()?)?;
            None
        } else {
            Some(self.head(lease.seq)?)
        };
        let seq = lease.seq.checked_add(1).ok_or("save overflow")?;
        let target = Image {
            seq,
            len: bytes.len(),
            sum: sum(bytes),
        };
        let mut h = Head {
            version: VERSION,
            run: self.run,
            base: target,
            target,
            stored: bytes.len(),
            stored_sum: target.sum,
        };
        let mut header = serde_json::to_vec(&h)?;
        let mut payload = bytes;
        let update;
        if self.incremental
            && let Some((image, base)) = lease.base
        {
            update = patch::encode(&base, bytes);
            if update.len() < bytes.len() {
                patch::visit(&base, &update, bytes.len(), |pos, chunk| {
                    check(bytes[pos..pos + chunk.len()] == *chunk)
                })?;
                let candidate = Head {
                    base: image,
                    stored: update.len(),
                    stored_sum: sum(&update),
                    ..h
                };
                let proposed = serde_json::to_vec(&candidate)?;
                if proposed.len() + update.len() < header.len() + bytes.len() {
                    h = candidate;
                    header = proposed;
                    payload = &update;
                }
            }
        }
        let path = self.object(seq);
        self.write_new(&path, payload)?;
        check(path.metadata()?.len() == payload.len() as u64)?;
        // No other writer can hold this generation's lease. Publish last.
        let next = self.dir.join(format!("next-{seq}"));
        self.write_new(&next, &header)?;
        fs::rename(next, self.dir.join("head"))?;
        if let Some(previous) = old {
            if previous.target.seq != previous.base.seq {
                fs::remove_file(self.object(previous.target.seq))?;
            }
            if previous.base.seq != h.base.seq {
                fs::remove_file(self.object(previous.base.seq))?;
            }
        }
        self.stats.bases += usize::from(h.base.seq == seq);
        self.stats.updates += usize::from(h.base.seq != seq);
        self.stats.retained = header.len()
            + h.base.len
            + if h.base.seq != seq { h.stored } else { 0 }
            + 8 * (seq as usize - 1);
        self.stats.peak_retained = self.stats.peak_retained.max(self.stats.retained);
        Ok(seq)
    }

    fn restore(&mut self, seq: u64, out: &mut Vec<u8>) -> Result<(Head, Vec<u8>)> {
        let h = self.head(seq)?;
        let mut base = Vec::new();
        if h.base.seq == seq {
            self.read_file(&self.object(seq), h.stored, out)?;
        } else {
            self.read_file(&self.object(h.base.seq), h.base.len, &mut base)?;
            check(sum(&base) == h.base.sum)?;
            let mut update = Vec::new();
            self.read_file(&self.object(seq), h.stored, &mut update)?;
            check(sum(&update) == h.stored_sum)?;
            out.clear();
            patch::visit(&base, &update, h.target.len, |_, chunk| {
                out.extend_from_slice(chunk);
                Ok(())
            })?;
        }
        check(sum(out) == h.target.sum)?;
        Ok((h, base))
    }

    /// Read-only escape to the unmodified standalone Rust checkpoint.
    pub fn export(&mut self, seq: u64) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.restore(seq, &mut bytes)?;
        footprint_rs::Checkpoint::load(&bytes)?;
        Ok(bytes)
    }

    // Claim before invoking any application work. A crashed owner leaves a
    // claim behind. Reconciliation is deliberately outside this experiment.
    pub fn claim(&mut self, seq: u64, out: &mut Vec<u8>) -> Result<Lease> {
        let (h, mut base) = self.restore(seq, out)?;
        self.write_new(&self.dir.join(format!("claim-{seq}")), &seq.to_le_bytes())?;
        self.stats.retained += 8;
        self.stats.peak_retained = self.stats.peak_retained.max(self.stats.retained);
        Ok(Lease {
            run: self.run,
            seq,
            base: self.incremental.then(|| {
                if h.base.seq == seq {
                    base.clone_from(out);
                }
                (h.base, base)
            }),
        })
    }

    pub fn finish(&mut self, lease: Lease) -> Result<()> {
        check(lease.run == self.run && lease.seq != 0)?;
        self.head(lease.seq)?;
        let done = self.dir.join("complete");
        self.write_new(&done, &lease.seq.to_le_bytes())?;
        fs::rename(done, self.dir.join("head"))?;
        Ok(())
    }
}

// Test data lives only in a directory we created ourselves.
pub struct Scratch(pub PathBuf);
impl Scratch {
    pub fn new() -> Result<Self> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let count = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("fp-l04-{}-{nonce}-{count}", std::process::id()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
