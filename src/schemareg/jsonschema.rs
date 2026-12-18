//! JSON Schema: payloads are JSON text; producing validates against the
//! schema (references are served from the registry, nothing is fetched
//! from the network).

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Result, anyhow, bail};
use jsonschema::{Retrieve, Uri, Validator};
use serde_json::Value;

use super::{Codec, Schema};

struct Refs(HashMap<String, Value>);

impl Retrieve for Refs {
    fn retrieve(
        &self,
        uri: &Uri<String>,
    ) -> std::result::Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        let s = uri.as_str();
        // References are registered by name, e.g. "address.json"; match the
        // full URI or its last path segment.
        let last = s.rsplit('/').next().unwrap_or(s);
        self.0
            .get(s)
            .or_else(|| self.0.get(last))
            .cloned()
            .ok_or_else(|| format!("reference {s} is not one of the schema's references").into())
    }
}

pub struct JsonSchemaCodec {
    validator: Validator,
}

pub fn compile(s: &Schema, refs: &[(String, Arc<Schema>)]) -> Result<JsonSchemaCodec> {
    let schema: Value = serde_json::from_str(&s.schema).map_err(|e| anyhow!("JSON schema: {e}"))?;
    let mut map = HashMap::new();
    for (name, r) in refs {
        let v: Value = serde_json::from_str(&r.schema)
            .map_err(|e| anyhow!("JSON schema reference {name}: {e}"))?;
        map.insert(name.clone(), v);
    }
    let validator = jsonschema::options()
        .with_retriever(Refs(map))
        .build(&schema)
        .map_err(|e| anyhow!("JSON schema: {e}"))?;
    Ok(JsonSchemaCodec { validator })
}

impl Codec for JsonSchemaCodec {
    fn decode(&self, payload: &[u8]) -> Result<(String, String)> {
        let text = std::str::from_utf8(payload)
            .map_err(|_| anyhow!("JSON schema payload is not UTF-8"))?;
        serde_json::from_str::<serde::de::IgnoredAny>(text)
            .map_err(|e| anyhow!("not valid JSON: {e}"))?;
        Ok((text.to_string(), String::new()))
    }

    fn encode(&self, text: &str, _: &str) -> Result<Vec<u8>> {
        let v: Value = serde_json::from_str(text).map_err(|e| anyhow!("not valid JSON: {e}"))?;
        let errs: Vec<String> = self
            .validator
            .iter_errors(&v)
            .take(5)
            .map(|e| format!("{} at {}", e, e.instance_path()))
            .collect();
        if !errs.is_empty() {
            bail!("JSON does not match the schema: {}", errs.join("; "));
        }
        // Compact form, as other serializers write it.
        Ok(v.to_string().into_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates() {
        let s = Schema {
            schema: r#"{"type":"object","properties":{"id":{"type":"integer"}},"required":["id"]}"#
                .into(),
            ..Default::default()
        };
        let c = compile(&s, &[]).unwrap();
        assert!(c.encode(r#"{"id":1}"#, "").is_ok());
        assert!(c.encode(r#"{"id":"x"}"#, "").is_err());
        assert_eq!(c.decode(br#"{"id":1}"#).unwrap().0, r#"{"id":1}"#);
    }
}
