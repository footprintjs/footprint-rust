use footprint_rs::*;
use serde_json::{Value, json};
use std::{io::Cursor, sync::Arc, time::Duration};
fn nested() -> Flow {
    let child = Flow::new().stage("leaf", |s| s.set("v", 4));
    let parent = Flow::new().subflow("child", child, &[], &[("v", "v")]);
    Flow::new()
        .subflow("parent", parent, &[], &[("v", "v")])
        .stage("end", |s| s.set("done", true))
}
#[test]
fn indexed_and_sequential_storage() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "fp-index-{}-{}.jsonl",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let sink = Arc::new(IndexedSink::new(FileSink::create(&path, 65536, 4096)?));
    let run = nested().run_with(Options::default().sink(sink.clone()))?;
    let live = sink.snapshot();
    drop(sink);
    let loaded = StoredRecord::published(&path, 65536, 4096);
    let bytes = std::fs::read(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let file = loaded?;
    assert!(live.complete());
    assert_eq!(file.logs.len(), 3);
    let mut reader = Cursor::new(&bytes);
    let root = file.logs.keys().next().unwrap();
    assert_eq!(file.subtree(root).count(), 3);
    assert_eq!(file.logs[root].record.replay()?, run.state);
    for (a, l) in &file.logs {
        assert_eq!(l.offsets, live.logs[a].offsets);
        for i in 0..l.offsets.len() {
            assert_eq!(live.lookup(&mut reader, a, i, 4096)?["idx"], i)
        }
    }
    assert!(StoredRecord::read(Cursor::new(&bytes), 10, 4096).is_err());
    assert!(StoredRecord::read(Cursor::new(&bytes), 65536, 50).is_err());
    assert!(!StoredRecord::read(Cursor::new(&bytes[..bytes.len() - 8]), 65536, 4096)?.complete());
    Ok(())
}
#[test]
fn negative_controls() -> Result<()> {
    let sink = MemorySink::default();
    nested().run_with(Options::default().sink(sink.clone()))?;
    let entries = sink.entries();
    for i in 0..entries.len() {
        let mut bad = entries.clone();
        bad.remove(i);
        assert!(!StoredRecord::from_entries(&bad).complete(), "removed {i}")
    }
    let mut bad = entries.clone();
    bad.push(json!({"kind":"future"}));
    assert!(!StoredRecord::from_entries(&bad).complete());
    let mut bad = entries.clone();
    let i = bad
        .iter()
        .position(|e| e["bundle"]["overwrite"]["v"] == 4)
        .unwrap();
    bad[i]["bundle"]["overwrite"] = json!({});
    assert!(!StoredRecord::from_entries(&bad).complete());
    let mut bad = entries.clone();
    let n = bad.len();
    bad.swap(n - 2, n - 3);
    assert!(!StoredRecord::from_entries(&bad).complete());
    let twice = [entries.clone(), entries].concat();
    assert!(!StoredRecord::from_entries(&twice).complete());
    Ok(())
}
struct Broken(&'static str);
impl Sink for Broken {
    fn write(&self, e: &Value) -> Result<()> {
        if e["kind"] == self.0 {
            Err(Error(self.0.into()))
        } else {
            Ok(())
        }
    }
    fn flush(&self) -> Result<()> {
        if self.0 == "flush" {
            Err(Error("flush".into()))
        } else {
            Ok(())
        }
    }
}
#[test]
fn injected_failures_and_manual_flush() -> Result<()> {
    let f = Flow::new().stage("s", |s| s.set("v", 4));
    for mode in [OnError::Report, OnError::Fail] {
        for failure in ["opened", "commit", "closed", "flush"] {
            let writer = Arc::new(Delivery::new(Broken(failure), mode, Flush::Auto, 0));
            let mut e = f.executor(Options::default().sink(writer.clone()));
            assert_eq!(e.run().is_err(), mode == OnError::Fail);
            if failure != "opened" {
                assert_eq!(e.snapshot().unwrap().state["v"], 4)
            }
            assert_eq!(writer.stats().last_error.unwrap().0, failure);
        }
    }
    let inner = MemorySink::default();
    let writer = Arc::new(Delivery::new(
        inner.clone(),
        OnError::Fail,
        Flush::Manual,
        3,
    ));
    f.run_with(Options::default().sink(writer.clone()))?;
    assert_eq!(writer.stats().pending, 3);
    assert!(writer.write(&Value::Null).is_err());
    assert!(writer.finish(Some(Duration::ZERO)).is_err());
    writer.finish(None)?;
    assert!(StoredRecord::from_entries(&inner.entries()).complete());
    Ok(())
}
