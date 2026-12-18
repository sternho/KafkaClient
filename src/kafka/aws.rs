//! SASL/AWS_MSK_IAM: a SigV4-signed "kafka-cluster:Connect" payload, and
//! the AWS credential chain (environment, ~/.aws/credentials and
//! ~/.aws/config profiles incl. SSO and credential_process).

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, anyhow, bail};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

use super::sasl::{Mechanism, OneShot, Session};
use crate::config;

#[derive(Clone)]
pub struct Creds {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: String,
    /// When temporary credentials expire.
    pub expires: Option<SystemTime>,
}

pub struct MskIam {
    cfg: config::Aws,
    cache: Mutex<Option<Creds>>,
}

impl MskIam {
    pub fn new(a: &config::Aws) -> Self {
        MskIam {
            cfg: a.clone(),
            cache: Mutex::new(None),
        }
    }

    fn creds(&self) -> Result<Creds> {
        if self.cfg.mode == "static" {
            return Ok(Creds {
                access_key: self.cfg.access_key_id.clone(),
                secret_key: self.cfg.secret_access_key.0.clone(),
                session_token: self.cfg.session_token.0.clone(),
                expires: None,
            });
        }
        let mut cache = self.cache.lock().unwrap();
        if let Some(c) = cache.as_ref() {
            let fresh = c
                .expires
                .is_none_or(|e| e > SystemTime::now() + Duration::from_secs(300));
            if fresh {
                return Ok(c.clone());
            }
        }
        let c = default_chain(&self.cfg.profile).context("AWS credentials")?;
        *cache = Some(c.clone());
        Ok(c)
    }
}

impl Mechanism for MskIam {
    fn name(&self) -> &str {
        config::MECH_AWS
    }
    fn start(&self, host: &str) -> Result<Box<dyn Session>> {
        let creds = self.creds()?;
        let region = region_from_host(host)
            .or_else(|| std::env::var("AWS_REGION").ok())
            .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
            .ok_or_else(|| anyhow!("cannot tell the AWS region from the broker host {host}"))?;
        let payload = sign_payload(host, &region, &creds, chrono::Utc::now());
        Ok(Box::new(OneShot(Some(payload.into_bytes()))))
    }
}

/// b-1.name.abc123.c2.kafka.us-east-1.amazonaws.com -> us-east-1
pub fn region_from_host(host: &str) -> Option<String> {
    let parts: Vec<&str> = host.split('.').collect();
    let i = parts
        .iter()
        .position(|p| *p == "kafka" || *p == "kafka-serverless")?;
    parts.get(i + 1).map(|s| s.to_string())
}

fn aws_encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn hmac(key: &[u8], data: &str) -> Vec<u8> {
    let mut m = Hmac::<Sha256>::new_from_slice(key).expect("hmac key");
    m.update(data.as_bytes());
    m.finalize().into_bytes().to_vec()
}

const SERVICE: &str = "kafka-cluster";
const EXPIRES: &str = "900";

/// The JSON auth payload the MSK IAM authenticator expects (version 2020_10_22).
pub fn sign_payload(
    host: &str,
    region: &str,
    c: &Creds,
    now: chrono::DateTime<chrono::Utc>,
) -> String {
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let day = now.format("%Y%m%d").to_string();
    let scope = format!("{day}/{region}/{SERVICE}/aws4_request");
    let credential = format!("{}/{scope}", c.access_key);
    let mut q: Vec<(String, String)> = vec![
        ("Action".into(), "kafka-cluster:Connect".into()),
        ("X-Amz-Algorithm".into(), "AWS4-HMAC-SHA256".into()),
        ("X-Amz-Credential".into(), credential.clone()),
        ("X-Amz-Date".into(), amz_date.clone()),
        ("X-Amz-Expires".into(), EXPIRES.into()),
        ("X-Amz-SignedHeaders".into(), "host".into()),
    ];
    if !c.session_token.is_empty() {
        q.push(("X-Amz-Security-Token".into(), c.session_token.clone()));
    }
    q.sort();
    let query = q
        .iter()
        .map(|(k, v)| format!("{}={}", aws_encode(k), aws_encode(v)))
        .collect::<Vec<_>>()
        .join("&");
    let empty_hash = hex::encode(Sha256::digest(b""));
    let canonical = format!("GET\n/\n{query}\nhost:{host}\n\nhost\n{empty_hash}");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical.as_bytes()))
    );
    let k = hmac(format!("AWS4{}", c.secret_key).as_bytes(), &day);
    let k = hmac(&k, region);
    let k = hmac(&k, SERVICE);
    let k = hmac(&k, "aws4_request");
    let sig = hex::encode(hmac(&k, &to_sign));
    let mut m = serde_json::Map::new();
    m.insert("version".into(), "2020_10_22".into());
    m.insert("host".into(), host.into());
    m.insert("user-agent".into(), "kafkaclient-ui".into());
    m.insert("action".into(), "kafka-cluster:Connect".into());
    m.insert("x-amz-algorithm".into(), "AWS4-HMAC-SHA256".into());
    m.insert("x-amz-credential".into(), credential.into());
    m.insert("x-amz-date".into(), amz_date.into());
    m.insert("x-amz-signedheaders".into(), "host".into());
    m.insert("x-amz-expires".into(), EXPIRES.into());
    m.insert("x-amz-signature".into(), sig.into());
    if !c.session_token.is_empty() {
        m.insert(
            "x-amz-security-token".into(),
            c.session_token.clone().into(),
        );
    }
    serde_json::Value::Object(m).to_string()
}

// ---------- credential chain ----------

fn aws_dir() -> Option<PathBuf> {
    std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(|h| PathBuf::from(h).join(".aws"))
}

type Ini = HashMap<String, HashMap<String, String>>;

fn parse_ini(text: &str) -> Ini {
    let mut out: Ini = HashMap::new();
    let mut section = String::new();
    for line in text.lines() {
        let l = line.trim();
        if l.is_empty() || l.starts_with('#') || l.starts_with(';') {
            continue;
        }
        if l.starts_with('[') && l.ends_with(']') {
            section = l[1..l.len() - 1].trim().to_string();
            out.entry(section.clone()).or_default();
        } else if let Some((k, v)) = l.split_once('=') {
            out.entry(section.clone())
                .or_default()
                .insert(k.trim().to_lowercase(), v.trim().to_string());
        }
    }
    out
}

fn read_ini(name: &str, env: &str) -> Ini {
    let path = std::env::var_os(env)
        .map(PathBuf::from)
        .or_else(|| aws_dir().map(|d| d.join(name)));
    path.and_then(|p| std::fs::read_to_string(p).ok())
        .map(|t| parse_ini(&t))
        .unwrap_or_default()
}

/// The default credential chain. An explicit profile skips the
/// environment variables, like the AWS SDKs do.
pub fn default_chain(profile: &str) -> Result<Creds> {
    if profile.is_empty()
        && let (Ok(ak), Ok(sk)) = (
            std::env::var("AWS_ACCESS_KEY_ID"),
            std::env::var("AWS_SECRET_ACCESS_KEY"),
        )
        && !ak.is_empty()
    {
        return Ok(Creds {
            access_key: ak,
            secret_key: sk,
            session_token: std::env::var("AWS_SESSION_TOKEN").unwrap_or_default(),
            expires: None,
        });
    }
    let name = if !profile.is_empty() {
        profile.to_string()
    } else {
        std::env::var("AWS_PROFILE").unwrap_or_else(|_| "default".into())
    };
    let creds = read_ini("credentials", "AWS_SHARED_CREDENTIALS_FILE");
    if let Some(p) = creds.get(&name)
        && let (Some(ak), Some(sk)) = (p.get("aws_access_key_id"), p.get("aws_secret_access_key"))
    {
        return Ok(Creds {
            access_key: ak.clone(),
            secret_key: sk.clone(),
            session_token: p.get("aws_session_token").cloned().unwrap_or_default(),
            expires: None,
        });
    }
    let cfg = read_ini("config", "AWS_CONFIG_FILE");
    let section = if name == "default" {
        "default".to_string()
    } else {
        format!("profile {name}")
    };
    let p = cfg
        .get(&section)
        .or_else(|| cfg.get(&name))
        .ok_or_else(|| anyhow!("no credentials found: profile {name:?} is not in ~/.aws/credentials or ~/.aws/config, and AWS_ACCESS_KEY_ID is not set"))?;
    if let (Some(ak), Some(sk)) = (p.get("aws_access_key_id"), p.get("aws_secret_access_key")) {
        return Ok(Creds {
            access_key: ak.clone(),
            secret_key: sk.clone(),
            session_token: p.get("aws_session_token").cloned().unwrap_or_default(),
            expires: None,
        });
    }
    if let Some(cmd) = p.get("credential_process") {
        return credential_process(cmd);
    }
    if p.contains_key("sso_session") || p.contains_key("sso_start_url") {
        return sso(&cfg, p);
    }
    if p.contains_key("role_arn") {
        bail!(
            "profile {name:?} assumes a role (role_arn), which is not supported yet; use an SSO profile, credential_process, or access keys"
        );
    }
    bail!("profile {name:?} has no usable credentials")
}

fn credential_process(cmd: &str) -> Result<Creds> {
    let out = std::process::Command::new("cmd")
        .args(["/C", cmd])
        .output()
        .context("credential_process")?;
    if !out.status.success() {
        bail!(
            "credential_process failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let v: serde_json::Value =
        serde_json::from_slice(&out.stdout).context("credential_process output")?;
    Ok(Creds {
        access_key: v["AccessKeyId"].as_str().unwrap_or_default().to_string(),
        secret_key: v["SecretAccessKey"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
        session_token: v["SessionToken"].as_str().unwrap_or_default().to_string(),
        expires: v["Expiration"]
            .as_str()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(SystemTime::from),
    })
}

fn sso(cfg: &Ini, p: &HashMap<String, String>) -> Result<Creds> {
    let (cache_key, region) = if let Some(sess) = p.get("sso_session") {
        let s = cfg
            .get(&format!("sso-session {sess}"))
            .ok_or_else(|| anyhow!("sso-session {sess:?} not found in ~/.aws/config"))?;
        (
            sess.clone(),
            s.get("sso_region").cloned().unwrap_or_default(),
        )
    } else {
        (
            p.get("sso_start_url").cloned().unwrap_or_default(),
            p.get("sso_region").cloned().unwrap_or_default(),
        )
    };
    let account = p
        .get("sso_account_id")
        .ok_or_else(|| anyhow!("sso_account_id is missing"))?;
    let role = p
        .get("sso_role_name")
        .ok_or_else(|| anyhow!("sso_role_name is missing"))?;
    let file = {
        use sha1::Digest as _;
        hex::encode(sha1::Sha1::digest(cache_key.as_bytes()))
    };
    let path = aws_dir()
        .ok_or_else(|| anyhow!("no home directory"))?
        .join("sso")
        .join("cache")
        .join(format!("{file}.json"));
    let text = std::fs::read_to_string(&path)
        .map_err(|_| anyhow!("no SSO login found; run `aws sso login` first"))?;
    let tok: serde_json::Value = serde_json::from_str(&text)?;
    if let Some(exp) = tok["expiresAt"]
        .as_str()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        && exp < chrono::Utc::now()
    {
        bail!("the SSO login has expired; run `aws sso login` again");
    }
    let access = tok["accessToken"]
        .as_str()
        .ok_or_else(|| anyhow!("SSO cache has no access token"))?;
    let url = format!(
        "https://portal.sso.{region}.amazonaws.com/federation/credentials?account_id={}&role_name={}",
        aws_encode(account),
        aws_encode(role)
    );
    let agent = crate::schemareg::http_agent(&Default::default(), &|s: &str| s.to_string())?;
    let mut resp = agent
        .get(&url)
        .header("x-amz-sso_bearer_token", access)
        .call()
        .map_err(|e| anyhow!("SSO: {e}"))?;
    let status = resp.status().as_u16();
    let body = resp.body_mut().read_to_string().unwrap_or_default();
    if status != 200 {
        bail!(
            "SSO GetRoleCredentials: HTTP {status}: {}",
            body.chars().take(200).collect::<String>()
        );
    }
    let v: serde_json::Value = serde_json::from_str(&body)?;
    let rc = &v["roleCredentials"];
    Ok(Creds {
        access_key: rc["accessKeyId"].as_str().unwrap_or_default().to_string(),
        secret_key: rc["secretAccessKey"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
        session_token: rc["sessionToken"].as_str().unwrap_or_default().to_string(),
        expires: rc["expiration"]
            .as_i64()
            .map(|ms| SystemTime::UNIX_EPOCH + Duration::from_millis(ms as u64)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn region() {
        assert_eq!(
            region_from_host("b-1.c.abc.c2.kafka.us-east-1.amazonaws.com").as_deref(),
            Some("us-east-1")
        );
        assert_eq!(
            region_from_host("boot-x.c1.kafka-serverless.eu-west-1.amazonaws.com").as_deref(),
            Some("eu-west-1")
        );
        assert_eq!(region_from_host("localhost"), None);
    }

    #[test]
    fn payload_is_signed_json() {
        let c = Creds {
            access_key: "AKID".into(),
            secret_key: "secret".into(),
            session_token: "tok".into(),
            expires: None,
        };
        let now = chrono::DateTime::parse_from_rfc3339("2020-10-22T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let p = sign_payload("b-1.x.kafka.us-east-1.amazonaws.com", "us-east-1", &c, now);
        let v: serde_json::Value = serde_json::from_str(&p).unwrap();
        assert_eq!(
            v["x-amz-credential"],
            "AKID/20201022/us-east-1/kafka-cluster/aws4_request"
        );
        assert_eq!(v["x-amz-date"], "20201022T120000Z");
        assert_eq!(v["x-amz-security-token"], "tok");
        assert_eq!(v["x-amz-signature"].as_str().unwrap().len(), 64);
    }

    #[test]
    fn ini() {
        let i = parse_ini("[default]\naws_access_key_id = A\n[profile x]\nsso_session=s\n");
        assert_eq!(i["default"]["aws_access_key_id"], "A");
        assert_eq!(i["profile x"]["sso_session"], "s");
    }
}
