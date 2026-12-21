use footprint_rs::{Error, Flow, Key, Options, Result, Stage};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Serialize, Deserialize, Debug, PartialEq)]
struct Cart {
    items: Vec<String>,
}

#[test]
fn typed_state_and_fallible_edits() -> Result<()> {
    const CART: Key<Cart> = Key::new("cart");
    const COUNT: Key<usize> = Key::new("count");
    let flow = Flow::new()
        .stage("add", |s| {
            assert!(
                s.edit(CART, |c| {
                    c.items.clear();
                    Err(Error("cannot clear".into()))
                })
                .is_err()
            );
            s.edit(CART, |c| {
                c.items.push("pear".to_string());
                Ok(())
            })
        })
        .map("count", CART, COUNT, |c| Ok(c.items.len()));
    let run = flow.run_with(Options::default().with_initial(
        CART,
        Cart {
            items: vec!["apple".into()],
        },
    )?)?;
    assert_eq!(run.value(COUNT)?, 2);
    assert_eq!(run.record.commit_log[1].trace[0].read_keys, ["cart"]);
    assert_eq!(run.state, run.record.replay()?);
    Ok(())
}

#[test]
fn projections_can_borrow_from_the_run() -> Result<()> {
    #[derive(Deserialize)]
    struct Output<'a> {
        name: &'a str,
    }
    let run = Flow::new()
        .stage("name", |s| s.set("name", "olive"))
        .run()?;
    let out: Output<'_> = run.output()?;
    let raw = run.state["name"].as_str().unwrap();
    assert!(std::ptr::eq(out.name, raw));
    let borrowed: &str = run.value(Key::new("name"))?;
    assert!(std::ptr::eq(borrowed, raw));
    assert!(run.value(Key::<u32>::new("name")).is_err());
    Ok(())
}

#[test]
fn typed_resource_is_shared_across_threads_and_excluded_from_checkpoints() -> Result<()> {
    struct Data {
        calls: AtomicUsize,
        bytes: Box<[u8]>,
    }
    let options = Options::default().with_resource(Data {
        calls: AtomicUsize::new(0),
        bytes: vec![13u8; 1 << 20].into_boxed_slice(),
    });
    let worker = |name| {
        Stage::new(name, |s| {
            let data = s.resource::<Data>()?;
            data.calls.fetch_add(1, Ordering::SeqCst);
            let one = data.bytes[0];
            s.set("value", one)
        })
    };
    let flow = Flow::new().fork(vec![worker("a"), worker("b")]).pausable(
        "wait",
        |_| Ok(Some("continue".into())),
        |_, _| Ok(()),
    );
    let footprint_rs::Outcome::Paused(c) = flow.start(options.clone())? else {
        panic!()
    };
    assert!(c.save()?.len() < 4096);
    assert_eq!(
        options
            .resources
            .get::<Data>()
            .unwrap()
            .calls
            .load(Ordering::SeqCst),
        2
    );
    Ok(())
}

#[test]
fn absent_and_null_remain_distinct() -> Result<()> {
    const FIELD: Key<Option<u32>> = Key::new("field");
    Flow::new()
        .stage("check", |s| {
            assert_eq!(s.optional(FIELD)?, None);
            s.put(FIELD, None)?;
            assert_eq!(s.optional(FIELD)?, Some(None));
            s.remove(FIELD)?;
            assert_eq!(s.optional(FIELD)?, None);
            Ok(())
        })
        .run()?;
    Ok(())
}

#[test]
fn typed_reads_follow_the_same_paths_before_and_after_commit() -> Result<()> {
    const ITEM: Key<u32> = Key::new("batch.values.1");
    let r = Flow::new()
        .stage("load", |s| {
            s.set("batch", serde_json::json!({"values":[3,7]}))?;
            assert_eq!(s.optional(ITEM)?, Some(7));
            assert_eq!(s.value(ITEM)?, 7);
            Ok(())
        })
        .run()?;
    assert_eq!(r.value(ITEM)?, 7);
    Ok(())
}
