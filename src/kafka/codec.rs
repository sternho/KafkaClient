//! Rendering keys and values as text, and turning user text into bytes.

use anyhow::{Result, anyhow, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;

use super::Conn;

pub const FMT_AUTO: &str = "auto";
pub const FMT_STRING: &str = "string";
pub const FMT_JSON: &str = "json";
pub const FMT_HEX: &str = "hex";
pub const FMT_BASE64: &str = "base64";
pub const FMT_INT32: &str = "int32";
pub const FMT_INT64: &str = "int64";
pub const FMT_NULL: &str = "null";
/// The Schema Registry (Confluent wire format).
pub const FMT_SCHEMA: &str = "schema";

pub const DISPLAY_FORMATS: [&str; 8] = [
    FMT_AUTO, FMT_SCHEMA, FMT_STRING, FMT_JSON, FMT_HEX, FMT_BASE64, FMT_INT32, FMT_INT64,
];
pub const PRODUCE_FORMATS: [&str; 8] = [
    FMT_STRING, FMT_JSON, FMT_SCHEMA, FMT_HEX, FMT_BASE64, FMT_INT32, FMT_INT64, FMT_NULL,
];

/// A key or value rendered as text.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Decoded {
    pub text: String,
    /// The format actually used.
    pub format: &'static str,
    pub null: bool,
    /// Confluent wire format schema id, if detected.
    pub schema_id: Option<u32>,
    /// AVRO, PROTOBUF or JSON when decoded via the registry.
    pub schema_type: String,
    /// Protobuf message name.
    pub schema_info: String,
    pub error: String,
}

fn printable(s: &str) -> bool {
    s.chars()
        .all(|c| c != '\u{FFFD}' && (!c.is_control() || c.is_whitespace()))
}

/// Magic byte 0 + 4-byte big-endian schema id.
pub fn split_wire(b: &[u8]) -> Option<(u32, &[u8])> {
    if b.len() >= 5 && b[0] == 0 {
        Some((u32::from_be_bytes([b[1], b[2], b[3], b[4]]), &b[5..]))
    } else {
        None
    }
}

/// Renders raw bytes in the requested format.
pub fn decode(b: Option<&[u8]>, format: &str) -> Decoded {
    let Some(b) = b else {
        return Decoded {
            null: true,
            format: FMT_NULL,
            ..Default::default()
        };
    };
    let d = |text: String, format: &'static str| Decoded {
        text,
        format,
        ..Default::default()
    };
    match format {
        "" | FMT_AUTO => {
            if let Ok(s) = std::str::from_utf8(b)
                && printable(s)
            {
                let t = s.trim_start();
                if (t.starts_with('{') || t.starts_with('['))
                    && serde_json::from_str::<serde::de::IgnoredAny>(s).is_ok()
                {
                    return d(s.to_string(), FMT_JSON);
                }
                return d(s.to_string(), FMT_STRING);
            }
            if let Some((id, rest)) = split_wire(b) {
                return Decoded {
                    text: hex::encode(rest),
                    format: FMT_HEX,
                    schema_id: Some(id),
                    ..Default::default()
                };
            }
            d(hex::encode(b), FMT_HEX)
        }
        FMT_STRING => d(String::from_utf8_lossy(b).into_owned(), FMT_STRING),
        FMT_JSON => {
            if serde_json::from_slice::<serde::de::IgnoredAny>(b).is_err() {
                return Decoded {
                    text: String::from_utf8_lossy(b).into_owned(),
                    format: FMT_STRING,
                    error: "not valid JSON".into(),
                    ..Default::default()
                };
            }
            d(String::from_utf8_lossy(b).into_owned(), FMT_JSON)
        }
        FMT_HEX => d(hex::encode(b), FMT_HEX),
        FMT_BASE64 => d(B64.encode(b), FMT_BASE64),
        FMT_INT32 => match <[u8; 4]>::try_from(b) {
            Ok(a) => d(i32::from_be_bytes(a).to_string(), FMT_INT32),
            Err(_) => Decoded {
                text: hex::encode(b),
                format: FMT_HEX,
                error: format!("expected 4 bytes for int32, got {}", b.len()),
                ..Default::default()
            },
        },
        FMT_INT64 => match <[u8; 8]>::try_from(b) {
            Ok(a) => d(i64::from_be_bytes(a).to_string(), FMT_INT64),
            Err(_) => Decoded {
                text: hex::encode(b),
                format: FMT_HEX,
                error: format!("expected 8 bytes for int64, got {}", b.len()),
                ..Default::default()
            },
        },
        other => Decoded {
            text: hex::encode(b),
            format: FMT_HEX,
            error: format!("unknown format {other}"),
            ..Default::default()
        },
    }
}

/// Converts user text into bytes for producing. None = null.
pub fn encode(s: Option<&str>, format: &str) -> Result<Option<Vec<u8>>> {
    let Some(s) = s else { return Ok(None) };
    Ok(Some(match format {
        FMT_NULL => return Ok(None),
        "" | FMT_STRING | FMT_AUTO => s.as_bytes().to_vec(),
        FMT_JSON => {
            serde_json::from_str::<serde::de::IgnoredAny>(s)
                .map_err(|e| anyhow!("not valid JSON: {e}"))?;
            s.as_bytes().to_vec()
        }
        FMT_HEX => hex::decode(s.split_whitespace().collect::<String>())
            .map_err(|e| anyhow!("invalid hex: {e}"))?,
        FMT_BASE64 => B64
            .decode(s.trim())
            .map_err(|e| anyhow!("invalid base64: {e}"))?,
        FMT_INT32 => s
            .trim()
            .parse::<i32>()
            .map_err(|e| anyhow!("int32: {e}"))?
            .to_be_bytes()
            .to_vec(),
        FMT_INT64 => s
            .trim()
            .parse::<i64>()
            .map_err(|e| anyhow!("int64: {e}"))?
            .to_be_bytes()
            .to_vec(),
        other => bail!("unknown format {other:?}"),
    }))
}

impl Conn {
    /// Renders bytes, using the Schema Registry for wire-format data in the
    /// auto and schema formats.
    pub fn decode(&self, b: Option<&[u8]>, format: &str) -> Decoded {
        if (format == FMT_SCHEMA || format == FMT_AUTO || format.is_empty())
            && let Some(bytes) = b
            && let Some((id, _)) = split_wire(bytes)
            && id > 0
            && let Some(reg) = &self.registry
        {
            match reg.decode_wire(bytes) {
                Ok(d) => {
                    return Decoded {
                        text: d.text,
                        format: FMT_JSON,
                        schema_id: Some(id),
                        schema_type: d.schema_type,
                        schema_info: d.info,
                        ..Default::default()
                    };
                }
                Err(e) => {
                    let mut out = decode(b, FMT_HEX);
                    out.schema_id = Some(id);
                    out.error = format!("{e:#}");
                    return out;
                }
            }
        }
        if format == FMT_SCHEMA {
            let mut out = decode(b, FMT_AUTO);
            if b.is_some() {
                out.error = if self.registry.is_none() {
                    "no Schema Registry configured for this cluster".into()
                } else {
                    "not in Schema Registry wire format".into()
                };
            }
            return out;
        }
        decode(b, format)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto() {
        assert_eq!(decode(Some(b"{\"a\":1}"), FMT_AUTO).format, FMT_JSON);
        assert_eq!(decode(Some(b"hello"), FMT_AUTO).format, FMT_STRING);
        assert_eq!(
            decode(Some(&[0, 0, 0, 0, 7, 1, 2]), FMT_AUTO).schema_id,
            Some(7)
        );
        assert_eq!(decode(Some(&[0xff, 0x01]), FMT_AUTO).text, "ff01");
        assert!(decode(None, FMT_AUTO).null);
    }

    #[test]
    fn ints_roundtrip() {
        let b = encode(Some("-5"), FMT_INT32).unwrap().unwrap();
        assert_eq!(decode(Some(&b), FMT_INT32).text, "-5");
        let b = encode(Some("123456789012"), FMT_INT64).unwrap().unwrap();
        assert_eq!(decode(Some(&b), FMT_INT64).text, "123456789012");
        assert!(encode(Some("{x"), FMT_JSON).is_err());
        assert_eq!(
            encode(Some("de ad"), FMT_HEX).unwrap().unwrap(),
            vec![0xde, 0xad]
        );
        assert_eq!(encode(Some("x"), FMT_NULL).unwrap(), None);
    }
}
