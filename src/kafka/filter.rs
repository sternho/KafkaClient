//! Message filters: contains / equals / regex / JSON path / exists, on the
//! key, value, headers or anything, combined with AND or OR.

use anyhow::{Result, bail};
use regex::Regex;
use serde_json::Value;

use super::codec::Decoded;

pub const FIELDS: [&str; 4] = ["value", "key", "header", "any"];
pub const OPS: [(&str, &str); 10] = [
    ("contains", "contains"),
    ("notContains", "does not contain"),
    ("equals", "equals"),
    ("notEquals", "does not equal"),
    ("regex", "matches regex"),
    ("notRegex", "does not match regex"),
    ("jsonEquals", "JSON field equals"),
    ("jsonContains", "JSON field contains"),
    ("exists", "exists"),
    ("notExists", "does not exist"),
];

#[derive(Clone, Debug, PartialEq)]
pub struct Filter {
    /// key, value, header, any.
    pub field: String,
    /// Header name for field=header; empty matches any header.
    pub header: String,
    pub op: String,
    /// JSON path like user.id or items[0].name (json ops only).
    pub path: String,
    pub value: String,
    pub case_sensitive: bool,
}

impl Default for Filter {
    fn default() -> Self {
        Filter {
            field: "value".into(),
            header: String::new(),
            op: "contains".into(),
            path: String::new(),
            value: String::new(),
            case_sensitive: false,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct FilterSet {
    pub or: bool,
    pub filters: Vec<Filter>,
}

struct Compiled {
    f: Filter,
    re: Option<Regex>,
    value: String,
    path: Vec<String>,
}

pub struct Matcher {
    or: bool,
    filters: Vec<Compiled>,
}

/// Splits "a.b[0].c" or "$.a.b.0.c" into [a, b, 0, c].
pub fn split_path(p: &str) -> Vec<String> {
    let p = p.trim().trim_start_matches('$').trim_start_matches('.');
    p.replace('[', ".")
        .replace(']', "")
        .split('.')
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect()
}

fn lookup<'a>(mut v: &'a Value, path: &[String]) -> Option<&'a Value> {
    for seg in path {
        v = match v {
            Value::Object(m) => m.get(seg)?,
            Value::Array(a) => a.get(seg.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(v)
}

fn json_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "null".into(),
        other => other.to_string(),
    }
}

pub fn compile(fs: &FilterSet) -> Result<Matcher> {
    let mut m = Matcher {
        or: fs.or,
        filters: vec![],
    };
    for (i, f) in fs.filters.iter().enumerate() {
        let mut f = f.clone();
        if f.op.is_empty() {
            f.op = "contains".into();
        }
        if f.field.is_empty() {
            f.field = "value".into();
        }
        let mut c = Compiled {
            value: if f.case_sensitive {
                f.value.clone()
            } else {
                f.value.to_lowercase()
            },
            re: None,
            path: vec![],
            f,
        };
        match c.f.op.as_str() {
            "regex" | "notRegex" => {
                let expr = if c.f.case_sensitive {
                    c.f.value.clone()
                } else {
                    format!("(?i){}", c.f.value)
                };
                c.re = Some(
                    Regex::new(&expr)
                        .map_err(|e| anyhow::anyhow!("filter {}: invalid regex: {e}", i + 1))?,
                );
            }
            "jsonEquals" | "jsonContains" => {
                if c.f.path.trim().is_empty() {
                    bail!("filter {}: JSON path is required", i + 1);
                }
                c.path = split_path(&c.f.path);
            }
            "contains" | "notContains" | "equals" | "notEquals" | "exists" | "notExists" => {}
            op => bail!("filter {}: unknown operator {op:?}", i + 1),
        }
        if !FIELDS.contains(&c.f.field.as_str()) {
            bail!("filter {}: unknown field {:?}", i + 1, c.f.field);
        }
        m.filters.push(c);
    }
    Ok(m)
}

/// The data a filter is evaluated against.
pub struct Candidate<'a> {
    pub key: &'a Decoded,
    pub value: &'a Decoded,
    pub headers: &'a [(String, String)],
    json: Option<Option<Value>>,
}

impl<'a> Candidate<'a> {
    pub fn new(key: &'a Decoded, value: &'a Decoded, headers: &'a [(String, String)]) -> Self {
        Candidate {
            key,
            value,
            headers,
            json: None,
        }
    }
    fn json(&mut self) -> Option<&Value> {
        if self.json.is_none() {
            let v = if self.value.null {
                None
            } else {
                serde_json::from_str(&self.value.text).ok()
            };
            self.json = Some(v);
        }
        self.json.as_ref().unwrap().as_ref()
    }
}

impl Compiled {
    fn text_match(&self, s: &str) -> bool {
        if let Some(re) = &self.re {
            return re.is_match(s);
        }
        let lower;
        let s = if self.f.case_sensitive {
            s
        } else {
            lower = s.to_lowercase();
            &lower
        };
        match self.f.op.as_str() {
            "contains" | "notContains" | "jsonContains" => s.contains(&self.value),
            "equals" | "notEquals" | "jsonEquals" => s == self.value,
            _ => false,
        }
    }

    fn texts<'b>(&self, c: &'b Candidate) -> Vec<&'b str> {
        let mut out = vec![];
        let headers = |out: &mut Vec<&'b str>, name: &str| {
            for (k, v) in c.headers {
                if name.is_empty() || k == name {
                    out.push(v.as_str());
                }
            }
        };
        match self.f.field.as_str() {
            "key" if !c.key.null => out.push(c.key.text.as_str()),
            "value" if !c.value.null => out.push(c.value.text.as_str()),
            "header" => headers(&mut out, &self.f.header),
            "any" => {
                if !c.key.null {
                    out.push(c.key.text.as_str());
                }
                if !c.value.null {
                    out.push(c.value.text.as_str());
                }
                headers(&mut out, "");
                for (k, _) in c.headers {
                    out.push(k.as_str());
                }
            }
            _ => {}
        }
        out
    }

    fn matches(&self, c: &mut Candidate) -> bool {
        match self.f.op.as_str() {
            "exists" | "notExists" => {
                let found = if self.f.field == "header" {
                    c.headers
                        .iter()
                        .any(|(k, _)| self.f.header.is_empty() || *k == self.f.header)
                } else {
                    !self.texts(c).is_empty()
                };
                found != (self.f.op == "notExists")
            }
            "jsonEquals" | "jsonContains" => {
                let path = self.path.clone();
                match c.json().and_then(|v| lookup(v, &path)) {
                    Some(v) => self.text_match(&json_text(v)),
                    None => false,
                }
            }
            op => {
                let any = self.texts(c).iter().any(|s| self.text_match(s));
                let negated = matches!(op, "notContains" | "notEquals" | "notRegex");
                any != negated
            }
        }
    }
}

impl Matcher {
    pub fn matches(&self, c: &mut Candidate) -> bool {
        if self.filters.is_empty() {
            return true;
        }
        for f in &self.filters {
            let ok = f.matches(c);
            if self.or && ok {
                return true;
            }
            if !self.or && !ok {
                return false;
            }
        }
        !self.or
    }

    /// The key, if the filters force an exact, case-sensitive key match (so
    /// only one partition needs to be scanned).
    pub fn exact_key(&self) -> Option<String> {
        if self.or && self.filters.len() > 1 {
            return None;
        }
        self.filters
            .iter()
            .find(|f| f.f.field == "key" && f.f.op == "equals" && f.f.case_sensitive)
            .map(|f| f.f.value.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kafka::codec::decode;

    fn run(fs: FilterSet, key: &str, value: &str, headers: &[(&str, &str)]) -> bool {
        let k = decode(Some(key.as_bytes()), "auto");
        let v = decode(Some(value.as_bytes()), "auto");
        let h: Vec<(String, String)> = headers
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect();
        compile(&fs)
            .unwrap()
            .matches(&mut Candidate::new(&k, &v, &h))
    }

    fn f(field: &str, op: &str, value: &str) -> Filter {
        Filter {
            field: field.into(),
            op: op.into(),
            value: value.into(),
            ..Default::default()
        }
    }

    #[test]
    fn ops() {
        let one = |x: Filter| FilterSet {
            or: false,
            filters: vec![x],
        };
        assert!(run(
            one(f("value", "contains", "WORLD")),
            "k",
            "hello world",
            &[]
        ));
        assert!(!run(
            one(Filter {
                case_sensitive: true,
                ..f("value", "contains", "WORLD")
            }),
            "k",
            "hello world",
            &[]
        ));
        assert!(run(one(f("key", "equals", "k1")), "k1", "v", &[]));
        assert!(run(one(f("value", "notContains", "zzz")), "k", "v", &[]));
        assert!(run(one(f("value", "regex", "^h.l+o")), "k", "hello", &[]));
        assert!(run(
            one(Filter {
                path: "user.id".into(),
                ..f("value", "jsonEquals", "42")
            }),
            "k",
            r#"{"user":{"id":42}}"#,
            &[]
        ));
        assert!(run(
            one(Filter {
                path: "items[1].n".into(),
                ..f("value", "jsonContains", "b")
            }),
            "k",
            r#"{"items":[{"n":"a"},{"n":"abc"}]}"#,
            &[]
        ));
        assert!(run(
            one(Filter {
                header: "trace".into(),
                ..f("header", "exists", "")
            }),
            "k",
            "v",
            &[("trace", "1")]
        ));
        assert!(run(
            one(Filter {
                header: "trace".into(),
                ..f("header", "notExists", "")
            }),
            "k",
            "v",
            &[("x", "1")]
        ));
        assert!(run(
            one(f("any", "contains", "trace")),
            "k",
            "v",
            &[("trace", "1")]
        ));
        let or = FilterSet {
            or: true,
            filters: vec![f("key", "equals", "a"), f("key", "equals", "b")],
        };
        assert!(run(or.clone(), "b", "v", &[]));
        let and = FilterSet { or: false, ..or };
        assert!(!run(and, "b", "v", &[]));
        assert!(compile(&one(f("value", "regex", "("))).is_err());
        assert!(compile(&one(f("value", "jsonEquals", "x"))).is_err());
    }

    #[test]
    fn exact_key() {
        let fs = FilterSet {
            or: false,
            filters: vec![Filter {
                case_sensitive: true,
                ..f("key", "equals", "k")
            }],
        };
        assert_eq!(compile(&fs).unwrap().exact_key().as_deref(), Some("k"));
        assert_eq!(split_path("$.a.b[0].c"), vec!["a", "b", "0", "c"]);
    }
}
