use footprint_rs::*;
use serde_json::{Value, json};
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let request: Value = serde_json::from_reader(std::io::stdin().lock())?;
    let store = if let Some(entries) = request.get("full").and_then(Value::as_array) {
        StoredRecord::from_js_full(entries)
    } else {
        StoredRecord::from_entries(request.as_array().ok_or("expected entries")?)
    };
    let logs = store
        .logs
        .iter()
        .map(|(address, log)| {
            let prefixes = (0..=log.record.commit_log.len())
                .map(|n| log.state_after(n))
                .collect::<Result<Vec<_>>>()?;
            let result = json!({
               "address":address, "outcome":log.outcome, "notes":log.notes, "pauses":log.pauses,
               "meta":log.meta, "gaps":log.gaps, "prefixes":prefixes
            });
            Ok(result)
        })
        .collect::<Result<Vec<_>>>()?;
    serde_json::to_writer(
        std::io::stdout().lock(),
        &json!({"complete":store.complete(),"unread":store.unread,"logs":logs}),
    )?;
    Ok(())
}
