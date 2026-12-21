//! Chart descriptions and optional JSON input/output contracts.
use crate::{Error, Flow, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Contract {
    pub input: Value,
    pub output: Value,
    pub description: Option<String>,
}
impl Contract {
    pub fn new(input: Value, output: Value) -> Self {
        Self {
            input,
            output,
            description: None,
        }
    }
    pub fn describe(mut self, description: &str) -> Self {
        self.description = Some(description.into());
        self
    }
}

/// Enforce the supported structural keywords. Unsupported assertion keywords
/// are refused rather than silently treating a stricter schema as satisfied.
pub fn validate_schema(schema: &Value, value: &Value) -> Result<()> {
    check_schema(schema)?;
    check(schema, value, "$")
}

// Check even alternatives that don't match and absent optional fields.
pub(crate) fn check_schema(schema: &Value) -> Result<()> {
    if schema.is_boolean() {
        return Ok(());
    }
    let invalid = || Error("malformed chart schema".into());
    let obj = schema.as_object().ok_or_else(invalid)?;
    for (key, rule) in obj {
        match key.as_str() {
            "properties" => {
                for sub in rule.as_object().ok_or_else(invalid)?.values() {
                    check_schema(sub)?
                }
            }
            "additionalProperties" | "items" => check_schema(rule)?,
            "oneOf" | "anyOf" | "allOf" => {
                for sub in rule
                    .as_array()
                    .filter(|a| !a.is_empty())
                    .ok_or_else(invalid)?
                {
                    check_schema(sub)?
                }
            }
            "required"
                if rule
                    .as_array()
                    .is_some_and(|a| a.iter().all(Value::is_string)) => {}
            "minimum" | "maximum" if rule.is_number() => {}
            "enum" if rule.as_array().is_some_and(|a| !a.is_empty()) => {}
            "type" => {
                let kind = |t: &Value| {
                    matches!(
                        t.as_str(),
                        Some(
                            "array"
                                | "object"
                                | "string"
                                | "number"
                                | "integer"
                                | "null"
                                | "boolean"
                        )
                    )
                };
                if !kind(rule)
                    && !rule
                        .as_array()
                        .is_some_and(|a| !a.is_empty() && a.iter().all(kind))
                {
                    return Err(invalid());
                }
            }
            "const" | "title" | "description" | "default" | "examples" | "$schema" | "$id" => {}
            _ => {
                return Err(Error(format!(
                    "unsupported or invalid schema keyword {key}"
                )));
            }
        }
    }
    Ok(())
}
fn check(schema: &Value, value: &Value, path: &str) -> Result<()> {
    if schema == true {
        return Ok(());
    }
    let fail = |why: &str| Error(format!("schema at {path}: {why}"));
    if schema == false {
        return Err(fail("value forbidden"));
    }
    let obj = schema
        .as_object()
        .ok_or_else(|| fail("expected an object schema"))?;
    for (key, rule) in obj {
        match key.as_str() {
            "type" => {
                let matches = |kind: &Value| match kind.as_str() {
                    Some("object") => value.is_object(),
                    Some("array") => value.is_array(),
                    Some("string") => value.is_string(),
                    Some("number") => value.is_number(),
                    Some("integer") => value.as_f64().is_some_and(|n| n.fract() == 0.0),
                    Some("boolean") => value.is_boolean(),
                    Some("null") => value.is_null(),
                    _ => false,
                };
                if !matches(rule)
                    && !rule
                        .as_array()
                        .is_some_and(|types| types.iter().any(matches))
                {
                    return Err(fail(&format!("expected {rule}")));
                }
            }
            "enum" => {
                if !rule
                    .as_array()
                    .is_some_and(|allowed| allowed.contains(value))
                {
                    return Err(fail("outside enum"));
                }
            }
            "const" => {
                if rule != value {
                    return Err(fail("constant mismatch"));
                }
            }
            "required" => {
                if value.is_object() {
                    for item in rule
                        .as_array()
                        .ok_or_else(|| fail("required must be an array"))?
                    {
                        let name = item.as_str().ok_or_else(|| fail("expected a field name"))?;
                        if value.get(name).is_none() {
                            return Err(fail(&format!("missing {name}")));
                        }
                    }
                }
            }
            "properties" => {
                for (name, sub) in rule.as_object().ok_or_else(|| fail("invalid properties"))? {
                    if let Some(field) = value.get(name) {
                        check(sub, field, &format!("{path}.{name}"))?
                    }
                }
            }
            "additionalProperties" => {
                if let Some(fields) = value.as_object() {
                    for (name, field) in fields {
                        if schema["properties"].get(name).is_none() {
                            if rule == false {
                                return Err(fail(&format!("unexpected {name}")));
                            }
                            check(rule, field, &format!("{path}.{name}"))?
                        }
                    }
                }
            }
            "items" => {
                if let Some(items) = value.as_array() {
                    for (index, item) in items.iter().enumerate() {
                        check(rule, item, &format!("{path}[{index}]"))?
                    }
                }
            }
            "minimum" | "maximum" => {
                if let Some(n) = value.as_f64() {
                    let limit = rule.as_f64().ok_or_else(|| fail("invalid numeric bound"))?;
                    if (key == "minimum" && n < limit) || (key == "maximum" && n > limit) {
                        return Err(fail("numeric bound"));
                    }
                }
            }
            "oneOf" | "anyOf" | "allOf" => {
                let rules = rule
                    .as_array()
                    .ok_or_else(|| fail("expected schema list"))?;
                let n = rules
                    .iter()
                    .filter(|s| check(s, value, path).is_ok())
                    .count();
                if (key == "oneOf" && n != 1)
                    || (key == "anyOf" && n == 0)
                    || (key == "allOf" && n != rules.len())
                {
                    return Err(fail(key));
                }
            }
            "title" | "description" | "default" | "examples" | "$schema" | "$id" => {}
            _ => return Err(fail(&format!("unsupported keyword {key}"))),
        }
    }
    Ok(())
}

impl Flow {
    pub fn contract(mut self, contract: Contract) -> Self {
        self.schema = Some(contract);
        self
    }
    pub fn to_mcp_tool(&self) -> Value {
        let name = self
            .nodes()
            .first()
            .map(|n| n.id.clone())
            .unwrap_or_else(|| "flow".into());
        let input = self
            .schema
            .as_ref()
            .map(|s| s.input.clone())
            .unwrap_or_else(
                || json!({"type":"object","properties":{},"additionalProperties":false}),
            );
        json!({"name":name,"description":self.describe(),"inputSchema":input})
    }
    pub fn to_openapi(&self) -> Value {
        let tool = self.to_mcp_tool();
        let name = tool["name"].as_str().unwrap_or("flow");
        let title = format!("FlowChart: {name}");
        let mut post = json!({"summary":title,"description":tool["description"],"responses":{"200":{"description":"Success"}}});
        if let Some(schema) = &self.schema {
            post["requestBody"] = json!({"content":{"application/json":{"schema":schema.input}}});
            post["responses"]["200"]["content"] =
                json!({"application/json":{"schema":schema.output}});
        }
        json!({"openapi":"3.1.0","info":{"title":title,"version":"1.0.0","description":tool["description"]},
               "paths":{(format!("/{name}")):{"post":post}}})
    }
}
