//! Avro: binary datum <-> JSON text, with named-type references.
#![allow(deprecated)] // the *_schemata helpers are simpler than the builders

use std::sync::Arc;

use anyhow::{Result, anyhow};
use apache_avro::Schema as AvroSchema;
use apache_avro::types::Value;

use super::{Codec, Schema};

pub struct AvroCodec {
    schema: AvroSchema,
    refs: Vec<AvroSchema>,
}

pub fn compile(s: &Schema, refs: &[(String, Arc<Schema>)]) -> Result<AvroCodec> {
    if refs.is_empty() {
        let schema = AvroSchema::parse_str(&s.schema).map_err(|e| anyhow!("avro schema: {e}"))?;
        return Ok(AvroCodec {
            schema,
            refs: vec![],
        });
    }
    let texts: Vec<&str> = refs.iter().map(|(_, r)| r.schema.as_str()).collect();
    let (schema, refs) = AvroSchema::parse_str_with_list(&s.schema, texts)
        .map_err(|e| anyhow!("avro schema: {e}"))?;
    Ok(AvroCodec { schema, refs })
}

/// Generic JSON -> Avro value; schema resolution then picks records,
/// unions, enums, ints and so on.
fn json_to_avro(j: serde_json::Value) -> Value {
    use serde_json::Value as J;
    match j {
        J::Null => Value::Null,
        J::Bool(b) => Value::Boolean(b),
        J::Number(n) => match n.as_i64() {
            Some(i) => Value::Long(i),
            None => Value::Double(n.as_f64().unwrap_or(0.0)),
        },
        J::String(s) => Value::String(s),
        J::Array(a) => Value::Array(a.into_iter().map(json_to_avro).collect()),
        J::Object(m) => Value::Map(m.into_iter().map(|(k, v)| (k, json_to_avro(v))).collect()),
    }
}

impl Codec for AvroCodec {
    fn decode(&self, payload: &[u8]) -> Result<(String, String)> {
        let mut r = payload;
        let refs: Vec<&AvroSchema> = self.refs.iter().collect();
        let v = apache_avro::from_avro_datum_schemata(&self.schema, refs, &mut r, None)
            .map_err(|e| anyhow!("avro: {e}"))?;
        let j: serde_json::Value = v
            .try_into()
            .map_err(|e: apache_avro::Error| anyhow!("avro: {e}"))?;
        Ok((j.to_string(), String::new()))
    }

    fn encode(&self, text: &str, _: &str) -> Result<Vec<u8>> {
        let j: serde_json::Value =
            serde_json::from_str(text).map_err(|e| anyhow!("not valid JSON: {e}"))?;
        let refs: Vec<&AvroSchema> = self.refs.iter().collect();
        let v = json_to_avro(j)
            .resolve_schemata(&self.schema, refs.clone())
            .map_err(|e| anyhow!("JSON does not match the Avro schema: {e}"))?;
        apache_avro::to_avro_datum_schemata(&self.schema, refs, v).map_err(|e| anyhow!("avro: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_with_reference() {
        let addr = Schema { schema: r#"{"type":"record","name":"Address","namespace":"x","fields":[{"name":"city","type":"string"}]}"#.into(), ..Default::default() };
        let main = Schema {
            schema: r#"{"type":"record","name":"User","namespace":"x","fields":[{"name":"id","type":"long"},{"name":"nick","type":["null","string"],"default":null},{"name":"addr","type":"x.Address"}]}"#.into(),
            ..Default::default()
        };
        let c = compile(&main, &[("x.Address".into(), Arc::new(addr))]).unwrap();
        let b = c
            .encode(r#"{"id":7,"nick":"bo","addr":{"city":"HK"}}"#, "")
            .unwrap();
        let (j, _) = c.decode(&b).unwrap();
        let v: serde_json::Value = serde_json::from_str(&j).unwrap();
        assert_eq!(v["id"], 7);
        assert_eq!(v["nick"], "bo");
        assert_eq!(v["addr"]["city"], "HK");
        assert!(c.encode(r#"{"id":"x"}"#, "").is_err());
    }
}
