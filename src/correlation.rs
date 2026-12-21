//! Trace context carried by the run environment.
use crate::{Error, Result, State};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Traceparent {
    pub trace_id: String,
    pub operation_id: String,
    pub flags: String,
    pub sampled: bool,
}

fn hex(s: &str, n: usize) -> bool {
    s.len() == n
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
fn nonzero(s: &str) -> bool {
    s.bytes().any(|b| b != b'0')
}
fn validate(trace: &str, operation: &str, flags: &str) -> Result<()> {
    if !hex(trace, 32) || !hex(operation, 16) || !hex(flags, 2) {
        return Err(Error("characters".into()));
    }
    if !nonzero(trace) {
        return Err(Error("zero-trace-id".into()));
    }
    if !nonzero(operation) {
        return Err(Error("zero-parent-id".into()));
    }
    Ok(())
}
pub fn parse_traceparent(s: &str) -> Result<Traceparent> {
    if !(55..=256).contains(&s.len()) {
        return Err(Error("length".into()));
    }
    let Some(header) = s.get(..55).filter(|v| v.is_ascii()) else {
        return Err(Error("characters".into()));
    };
    let v = &header[..2];
    if !hex(v, 2) || v == "ff" {
        return Err(Error("version".into()));
    }
    if v == "00" && s.len() != 55 {
        return Err(Error("length".into()));
    }
    if [2, 35, 52].iter().any(|&i| header.as_bytes()[i] != b'-')
        || (s.len() > 55 && s.as_bytes()[55] != b'-')
    {
        return Err(Error("characters".into()));
    }
    let (trace, op, flags) = (&header[3..35], &header[36..52], &header[53..]);
    validate(trace, op, flags)?;
    Ok(Traceparent {
        trace_id: trace.into(),
        operation_id: op.into(),
        flags: flags.into(),
        sampled: u8::from_str_radix(flags, 16).expect("validated hex") & 1 == 1,
    })
}
pub fn format_traceparent(fields: &Traceparent) -> Result<String> {
    validate(&fields.trace_id, &fields.operation_id, &fields.flags)?;
    let flags = (u8::from_str_radix(&fields.flags, 16).expect("validated hex") & 0xfe)
        | u8::from(fields.sampled);
    Ok(format!(
        "00-{}-{}-{flags:02x}",
        fields.trace_id, fields.operation_id
    ))
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Correlation {
    pub trace_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sampled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traceparent: Option<String>,
}

pub(crate) fn admit(env: &mut State) -> Result<Option<Correlation>> {
    let incoming = env
        .remove("traceparent")
        .map(|v| parse_traceparent(v.as_str().ok_or_else(|| Error("not-a-string".into()))?))
        .transpose()?;
    let explicit = |name: &str| -> Result<Option<String>> {
        let Some(value) = env.get(name) else {
            return Ok(None);
        };
        if value == "" {
            return Ok(None);
        }
        value
            .as_str()
            .filter(|v| v.len() <= 256 && v.bytes().all(|b| b.is_ascii_graphic()))
            .map(|v| Some(v.to_owned()))
            .ok_or_else(|| Error(format!("invalid {name}")))
    };
    let trace = explicit("traceId")?.or_else(|| incoming.as_ref().map(|v| v.trace_id.clone()));
    let op = explicit("operationId")?;
    let Some(trace_id) = trace else {
        return if op.is_some() {
            Err(Error("operationId requires traceId".into()))
        } else {
            Ok(None)
        };
    };
    let same = incoming.filter(|v| v.trace_id == trace_id);
    let operation_id = op.or_else(|| same.as_ref().map(|v| v.operation_id.clone()));
    let sampled = same.as_ref().map(|v| v.sampled);
    let mut traceparent = None;
    if let (Some(mut header), Some(operation)) = (same, &operation_id)
        && hex(operation, 16)
        && nonzero(operation)
    {
        header.operation_id = operation.clone();
        let value = format_traceparent(&header)?;
        env.insert("traceparent".into(), json!(value));
        traceparent = Some(value);
    }
    Ok(Some(Correlation {
        trace_id,
        operation_id,
        sampled,
        traceparent,
    }))
}
