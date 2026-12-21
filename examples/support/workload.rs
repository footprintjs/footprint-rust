use footprint_rs::Flow;
use serde_json::{Value, json};
pub fn chart() -> Flow {
    let samples = (0..512u32).map(Value::from).collect::<Vec<_>>();
    Flow::new()
        .stage("seed", move |s| s.set("data", samples.clone()))
        .stage("extend", |s| s.append("data", vec![json!(512)]))
        .stage("sum", |s| {
            let total = s
                .read("data")?
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_u64().unwrap())
                .sum::<u64>();
            s.set("total", total)
        })
}
