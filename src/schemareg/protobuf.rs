//! Protobuf: compiles .proto text (with references as imports) and converts
//! Confluent-framed messages (message-index list + body) to JSON and back.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Result, anyhow, bail};
use prost::Message as _;
use prost_reflect::{DynamicMessage, FileDescriptor, MessageDescriptor, SerializeOptions};
use protox::file::{ChainFileResolver, File, FileResolver, GoogleFileResolver};

use super::{Codec, Schema};

const MAIN: &str = "__schema__.proto";

struct MapResolver(HashMap<String, String>);

impl FileResolver for MapResolver {
    fn open_file(&self, name: &str) -> std::result::Result<File, protox::Error> {
        match self.0.get(name) {
            Some(src) => File::from_source(name, src),
            None => Err(protox::Error::file_not_found(name)),
        }
    }
}

pub struct ProtoCodec {
    file: FileDescriptor,
}

pub fn compile(s: &Schema, refs: &[(String, Arc<Schema>)]) -> Result<ProtoCodec> {
    let mut files: HashMap<String, String> = refs
        .iter()
        .map(|(n, r)| (n.clone(), r.schema.clone()))
        .collect();
    files.insert(MAIN.into(), s.schema.clone());
    let mut chain = ChainFileResolver::new();
    chain.add(MapResolver(files));
    chain.add(GoogleFileResolver::new());
    let mut c = protox::Compiler::with_file_resolver(chain);
    c.include_imports(true);
    c.open_file(MAIN)
        .map_err(|e| anyhow!("protobuf schema: {e}"))?;
    let pool = c.descriptor_pool();
    let file = pool
        .get_file_by_name(MAIN)
        .ok_or_else(|| anyhow!("protobuf schema: compiled file missing"))?;
    Ok(ProtoCodec { file })
}

fn read_varint(b: &mut &[u8]) -> Result<i64> {
    let v = prost::encoding::decode_varint(b)
        .map_err(|_| anyhow!("protobuf: invalid message index header"))?;
    Ok(((v >> 1) as i64) ^ -((v & 1) as i64)) // zigzag
}

fn write_varint(out: &mut Vec<u8>, v: i64) {
    prost::encoding::encode_varint(((v << 1) ^ (v >> 63)) as u64, out);
}

/// Parses the Confluent message-index list: count, then indexes (a count
/// of 0 means [0]).
fn read_indexes(b: &mut &[u8]) -> Result<Vec<usize>> {
    let n = read_varint(b)?;
    if !(0..=64).contains(&n) {
        bail!("protobuf: invalid message index header");
    }
    if n == 0 {
        return Ok(vec![0]);
    }
    let mut out = vec![];
    for _ in 0..n {
        let v = read_varint(b)?;
        if v < 0 {
            bail!("protobuf: invalid message index");
        }
        out.push(v as usize);
    }
    Ok(out)
}

impl ProtoCodec {
    fn walk(ms: impl Iterator<Item = MessageDescriptor>, out: &mut Vec<MessageDescriptor>) {
        for m in ms {
            if m.is_map_entry() {
                continue;
            }
            out.push(m.clone());
            Self::walk(m.child_messages(), out);
        }
    }

    fn all(&self) -> Vec<MessageDescriptor> {
        let mut v = vec![];
        Self::walk(self.file.messages(), &mut v);
        v
    }

    fn find(&self, name: &str) -> Result<MessageDescriptor> {
        if name.is_empty() {
            return self
                .file
                .messages()
                .next()
                .ok_or_else(|| anyhow!("protobuf schema has no messages"));
        }
        self.all()
            .into_iter()
            .find(|m| m.full_name() == name || m.name() == name)
            .ok_or_else(|| anyhow!("message {name:?} not found in schema"))
    }

    /// Message index path from the file down to md.
    fn path(&self, md: &MessageDescriptor) -> Vec<usize> {
        let mut path = vec![];
        let mut cur = md.clone();
        loop {
            let siblings: Vec<MessageDescriptor> = match cur.parent_message() {
                Some(p) => p.child_messages().collect(),
                None => self.file.messages().collect(),
            };
            path.insert(
                0,
                siblings
                    .iter()
                    .position(|s| s.full_name() == cur.full_name())
                    .unwrap_or(0),
            );
            match cur.parent_message() {
                Some(p) => cur = p,
                None => break,
            }
        }
        path
    }
}

impl Codec for ProtoCodec {
    fn decode(&self, payload: &[u8]) -> Result<(String, String)> {
        let mut b = payload;
        let idx = read_indexes(&mut b)?;
        let mut md: Option<MessageDescriptor> = None;
        for x in &idx {
            let list: Vec<MessageDescriptor> = match &md {
                None => self.file.messages().collect(),
                Some(m) => m.child_messages().collect(),
            };
            md = Some(
                list.get(*x)
                    .cloned()
                    .ok_or_else(|| anyhow!("protobuf: message index {idx:?} not in schema"))?,
            );
        }
        let md = md.ok_or_else(|| anyhow!("protobuf: empty message index"))?;
        let name = md.full_name().to_string();
        let msg = DynamicMessage::decode(md, b).map_err(|e| anyhow!("protobuf: {e}"))?;
        let mut out = Vec::new();
        let mut ser = serde_json::Serializer::new(&mut out);
        msg.serialize_with_options(
            &mut ser,
            &SerializeOptions::new().use_proto_field_name(true),
        )
        .map_err(|e| anyhow!("protobuf: {e}"))?;
        Ok((String::from_utf8(out)?, name))
    }

    fn encode(&self, text: &str, message: &str) -> Result<Vec<u8>> {
        let md = self.find(message)?;
        let mut de = serde_json::Deserializer::from_str(text);
        let msg = DynamicMessage::deserialize(md.clone(), &mut de)
            .map_err(|e| anyhow!("JSON does not match {}: {e}", md.full_name()))?;
        let path = self.path(&md);
        let mut out = vec![];
        if path == [0] {
            write_varint(&mut out, 0);
        } else {
            write_varint(&mut out, path.len() as i64);
            for x in path {
                write_varint(&mut out, x as i64);
            }
        }
        msg.encode(&mut out)?;
        Ok(out)
    }

    fn messages(&self) -> Vec<String> {
        self.all()
            .iter()
            .map(|m| m.full_name().to_string())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_nested_and_import() {
        let common = Schema { schema: "syntax = \"proto3\";\npackage c;\nmessage Money { string currency = 1; int64 units = 2; }\n".into(), ..Default::default() };
        let main = Schema {
            schema: "syntax = \"proto3\";\npackage p;\nimport \"common.proto\";\nimport \"google/protobuf/timestamp.proto\";\nmessage Order { string id = 1; c.Money total = 2; message Line { string sku = 1; } repeated Line lines = 3; google.protobuf.Timestamp at = 4; }\nmessage Other { int32 x = 1; }\n".into(),
            ..Default::default()
        };
        let c = compile(&main, &[("common.proto".into(), Arc::new(common))]).unwrap();
        assert!(c.messages().contains(&"p.Order.Line".to_string()));
        let b = c
            .encode(
                r#"{"id":"o1","total":{"currency":"HKD","units":"5"},"lines":[{"sku":"a"}]}"#,
                "",
            )
            .unwrap();
        assert_eq!(b[0], 0); // first message: index list [0] is written as 0
        let (j, name) = c.decode(&b).unwrap();
        assert_eq!(name, "p.Order");
        let v: serde_json::Value = serde_json::from_str(&j).unwrap();
        assert_eq!(v["total"]["currency"], "HKD");
        let b = c.encode(r#"{"sku":"z"}"#, "p.Order.Line").unwrap();
        let (_, name) = c.decode(&b).unwrap();
        assert_eq!(name, "p.Order.Line");
        let b = c.encode(r#"{"x":3}"#, "Other").unwrap();
        assert_eq!(c.decode(&b).unwrap().1, "p.Other");
    }
}
