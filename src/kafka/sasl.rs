//! SASL mechanisms: PLAIN, SCRAM-SHA-256/512, OAUTHBEARER and AWS_MSK_IAM.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256, Sha512};

use crate::config::{self, Sasl};

/// A SASL mechanism, shared by every connection of a cluster.
pub trait Mechanism: Send + Sync {
    fn name(&self) -> &str;
    fn start(&self, host: &str) -> Result<Box<dyn Session>>;
}

/// One authentication exchange.
pub trait Session {
    fn first(&mut self) -> Result<Vec<u8>>;
    /// Handles the server's answer; Some(bytes) continues the exchange.
    fn next(&mut self, server: &[u8]) -> Result<Option<Vec<u8>>>;
}

pub fn mechanism(s: &Sasl) -> Result<Arc<dyn Mechanism>> {
    Ok(match s.mechanism.as_str() {
        config::MECH_PLAIN => Arc::new(Plain {
            user: s.username.clone(),
            pass: s.password.0.clone(),
        }),
        config::MECH_SCRAM_256 => Arc::new(Scram {
            user: s.username.clone(),
            pass: s.password.0.clone(),
            sha512: false,
        }),
        config::MECH_SCRAM_512 => Arc::new(Scram {
            user: s.username.clone(),
            pass: s.password.0.clone(),
            sha512: true,
        }),
        config::MECH_OAUTH => Arc::new(OAuthBearer::new(&s.oauth)),
        config::MECH_AWS => Arc::new(super::aws::MskIam::new(&s.aws)),
        m => bail!("unsupported SASL mechanism {m:?}"),
    })
}

// ---------- PLAIN ----------

struct Plain {
    user: String,
    pass: String,
}

impl Mechanism for Plain {
    fn name(&self) -> &str {
        config::MECH_PLAIN
    }
    fn start(&self, _: &str) -> Result<Box<dyn Session>> {
        Ok(Box::new(OneShot(Some(
            format!("\0{}\0{}", self.user, self.pass).into_bytes(),
        ))))
    }
}

/// A mechanism that sends one message and is done.
pub struct OneShot(pub Option<Vec<u8>>);

impl Session for OneShot {
    fn first(&mut self) -> Result<Vec<u8>> {
        self.0
            .take()
            .ok_or_else(|| anyhow!("SASL message already sent"))
    }
    fn next(&mut self, server: &[u8]) -> Result<Option<Vec<u8>>> {
        if !server.is_empty() && server.starts_with(b"{") {
            // OAUTHBEARER failure details.
            bail!("{}", String::from_utf8_lossy(server));
        }
        Ok(None)
    }
}

// ---------- SCRAM ----------

struct Scram {
    user: String,
    pass: String,
    sha512: bool,
}

impl Mechanism for Scram {
    fn name(&self) -> &str {
        if self.sha512 {
            config::MECH_SCRAM_512
        } else {
            config::MECH_SCRAM_256
        }
    }
    fn start(&self, _: &str) -> Result<Box<dyn Session>> {
        let nonce = B64.encode(rand::random::<[u8; 24]>());
        let user = self.user.replace('=', "=3D").replace(',', "=2C");
        Ok(Box::new(ScramSession {
            pass: self.pass.clone(),
            sha512: self.sha512,
            bare: format!("n={user},r={nonce}"),
            nonce,
            auth_message: String::new(),
            server_key: vec![],
            step: 0,
        }))
    }
}

struct ScramSession {
    pass: String,
    sha512: bool,
    nonce: String,
    bare: String,
    auth_message: String,
    server_key: Vec<u8>,
    step: u8,
}

fn hmac_sha(sha512: bool, key: &[u8], data: &[u8]) -> Vec<u8> {
    if sha512 {
        let mut m = Hmac::<Sha512>::new_from_slice(key).expect("hmac key");
        m.update(data);
        m.finalize().into_bytes().to_vec()
    } else {
        let mut m = Hmac::<Sha256>::new_from_slice(key).expect("hmac key");
        m.update(data);
        m.finalize().into_bytes().to_vec()
    }
}

fn hash(sha512: bool, data: &[u8]) -> Vec<u8> {
    if sha512 {
        Sha512::digest(data).to_vec()
    } else {
        Sha256::digest(data).to_vec()
    }
}

fn scram_attrs(msg: &str) -> std::collections::HashMap<char, String> {
    msg.split(',')
        .filter_map(|kv| {
            let mut ch = kv.chars();
            let k = ch.next()?;
            kv.get(2..).map(|v| (k, v.to_string()))
        })
        .collect()
}

impl Session for ScramSession {
    fn first(&mut self) -> Result<Vec<u8>> {
        Ok(format!("n,,{}", self.bare).into_bytes())
    }

    fn next(&mut self, server: &[u8]) -> Result<Option<Vec<u8>>> {
        let msg =
            std::str::from_utf8(server).map_err(|_| anyhow!("SCRAM: invalid server message"))?;
        self.step += 1;
        match self.step {
            1 => {
                let a = scram_attrs(msg);
                if let Some(e) = a.get(&'e') {
                    bail!("SCRAM: {e}");
                }
                let r = a.get(&'r').ok_or_else(|| anyhow!("SCRAM: missing nonce"))?;
                if !r.starts_with(&self.nonce) {
                    bail!("SCRAM: server nonce does not match");
                }
                let salt =
                    B64.decode(a.get(&'s').ok_or_else(|| anyhow!("SCRAM: missing salt"))?)?;
                let iters: u32 = a
                    .get(&'i')
                    .and_then(|i| i.parse().ok())
                    .ok_or_else(|| anyhow!("SCRAM: bad iteration count"))?;
                let mut salted = vec![0u8; if self.sha512 { 64 } else { 32 }];
                if self.sha512 {
                    pbkdf2::pbkdf2_hmac::<Sha512>(self.pass.as_bytes(), &salt, iters, &mut salted);
                } else {
                    pbkdf2::pbkdf2_hmac::<Sha256>(self.pass.as_bytes(), &salt, iters, &mut salted);
                }
                let client_key = hmac_sha(self.sha512, &salted, b"Client Key");
                let stored_key = hash(self.sha512, &client_key);
                let without_proof = format!("c=biws,r={r}");
                self.auth_message = format!("{},{msg},{without_proof}", self.bare);
                let sig = hmac_sha(self.sha512, &stored_key, self.auth_message.as_bytes());
                let proof: Vec<u8> = client_key.iter().zip(sig).map(|(a, b)| a ^ b).collect();
                self.server_key = hmac_sha(self.sha512, &salted, b"Server Key");
                Ok(Some(
                    format!("{without_proof},p={}", B64.encode(proof)).into_bytes(),
                ))
            }
            2 => {
                let a = scram_attrs(msg);
                if let Some(e) = a.get(&'e') {
                    bail!("SCRAM: {e}");
                }
                let v = B64.decode(
                    a.get(&'v')
                        .ok_or_else(|| anyhow!("SCRAM: missing server signature"))?,
                )?;
                let want = hmac_sha(self.sha512, &self.server_key, self.auth_message.as_bytes());
                if v != want {
                    bail!("SCRAM: server signature does not match");
                }
                Ok(None)
            }
            _ => bail!("SCRAM: unexpected message"),
        }
    }
}

// ---------- OAUTHBEARER ----------

struct OAuthBearer {
    cfg: config::OAuth,
    cache: Mutex<Option<(String, Instant)>>,
}

impl OAuthBearer {
    fn new(o: &config::OAuth) -> Self {
        OAuthBearer {
            cfg: o.clone(),
            cache: Mutex::new(None),
        }
    }

    fn token(&self) -> Result<String> {
        if self.cfg.mode != "clientCredentials" {
            return Ok(self.cfg.token.0.clone());
        }
        let mut cache = self.cache.lock().unwrap();
        if let Some((t, exp)) = cache.as_ref()
            && Instant::now() < *exp
        {
            return Ok(t.clone());
        }
        let (t, ttl) = client_credentials_token(&self.cfg)?;
        // Refresh shortly before the token expires.
        let ttl = ttl
            .saturating_sub(Duration::from_secs(30))
            .max(Duration::from_secs(10));
        *cache = Some((t.clone(), Instant::now() + ttl));
        Ok(t)
    }
}

/// OAuth 2 client credentials grant.
fn client_credentials_token(o: &config::OAuth) -> Result<(String, Duration)> {
    let agent = crate::schemareg::http_agent(&Default::default(), &|s: &str| s.to_string())?;
    let mut form = vec![("grant_type", "client_credentials")];
    if !o.scope.trim().is_empty() {
        form.push(("scope", o.scope.trim()));
    }
    let basic = B64.encode(format!(
        "{}:{}",
        urlencode(&o.client_id),
        urlencode(o.client_secret.as_str())
    ));
    let mut resp = agent
        .post(&o.token_url)
        .header("Authorization", &format!("Basic {basic}"))
        .header("Accept", "application/json")
        .send_form(form)
        .map_err(|e| anyhow!("OAUTHBEARER token: {e}"))?;
    let status = resp.status().as_u16();
    let body = resp.body_mut().read_to_string().unwrap_or_default();
    if status != 200 {
        bail!(
            "OAUTHBEARER token: HTTP {status}: {}",
            body.chars().take(300).collect::<String>()
        );
    }
    let v: serde_json::Value =
        serde_json::from_str(&body).map_err(|e| anyhow!("OAUTHBEARER token: {e}"))?;
    let tok = v["access_token"]
        .as_str()
        .ok_or_else(|| anyhow!("OAUTHBEARER token: no access_token in response"))?;
    let ttl = v["expires_in"].as_u64().unwrap_or(300);
    Ok((tok.to_string(), Duration::from_secs(ttl)))
}

fn urlencode(s: &str) -> String {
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

impl Mechanism for OAuthBearer {
    fn name(&self) -> &str {
        config::MECH_OAUTH
    }
    fn start(&self, _: &str) -> Result<Box<dyn Session>> {
        let tok = self.token()?;
        let mut msg = format!("n,,\x01auth=Bearer {tok}\x01");
        for (k, v) in &self.cfg.extensions {
            if !k.is_empty() {
                msg.push_str(&format!("{k}={v}\x01"));
            }
        }
        msg.push('\x01');
        Ok(Box::new(OneShot(Some(msg.into_bytes()))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // RFC 7677 test vector for SCRAM-SHA-256.
    #[test]
    fn scram_sha256_rfc7677() {
        let mut s = ScramSession {
            pass: "pencil".into(),
            sha512: false,
            nonce: "rOprNGfwEbeRWgbNEkqO".into(),
            bare: "n=user,r=rOprNGfwEbeRWgbNEkqO".into(),
            auth_message: String::new(),
            server_key: vec![],
            step: 0,
        };
        assert_eq!(s.first().unwrap(), b"n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        let fin = s
            .next(b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
            .unwrap()
            .unwrap();
        assert_eq!(
            String::from_utf8(fin).unwrap(),
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        assert!(
            s.next(b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
                .unwrap()
                .is_none()
        );
    }
}
