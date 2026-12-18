//! Secret encryption for config.yaml. On Windows secrets are encrypted with
//! DPAPI for the current user, so a copied config.yaml cannot be read by
//! another Windows account or machine. The "dpapi:" / "b64:" prefixes are
//! the same as the Go version used.

use anyhow::{Result, anyhow, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;

const DPAPI_PREFIX: &str = "dpapi:";
const PLAIN_PREFIX: &str = "b64:";

pub fn encrypt(plain: &str) -> Result<String> {
    if plain.is_empty() {
        return Ok(String::new());
    }
    #[cfg(windows)]
    {
        Ok(format!(
            "{DPAPI_PREFIX}{}",
            B64.encode(win::protect(plain.as_bytes())?)
        ))
    }
    #[cfg(not(windows))]
    {
        Ok(format!("{PLAIN_PREFIX}{}", B64.encode(plain.as_bytes())))
    }
}

pub fn decrypt(s: &str) -> Result<String> {
    if s.is_empty() {
        return Ok(String::new());
    }
    if let Some(rest) = s.strip_prefix(PLAIN_PREFIX) {
        return Ok(String::from_utf8(B64.decode(rest.trim())?)?);
    }
    let Some(rest) = s.strip_prefix(DPAPI_PREFIX) else {
        bail!("unknown secret encoding");
    };
    let raw = B64
        .decode(rest.trim())
        .map_err(|_| anyhow!("corrupt secret"))?;
    if raw.is_empty() {
        bail!("corrupt secret");
    }
    #[cfg(windows)]
    {
        Ok(String::from_utf8(win::unprotect(&raw)?)?)
    }
    #[cfg(not(windows))]
    {
        bail!("DPAPI secrets can only be read on Windows")
    }
}

#[cfg(windows)]
mod win {
    use anyhow::{Result, bail};
    use windows_sys::Win32::Foundation::LocalFree;
    use windows_sys::Win32::Security::Cryptography::{
        CRYPT_INTEGER_BLOB, CRYPTPROTECT_UI_FORBIDDEN, CryptProtectData, CryptUnprotectData,
    };

    fn take(out: CRYPT_INTEGER_BLOB) -> Vec<u8> {
        // SAFETY: the API returned a buffer of cbData bytes that we must free.
        unsafe {
            let v = std::slice::from_raw_parts(out.pbData, out.cbData as usize).to_vec();
            LocalFree(out.pbData as _);
            v
        }
    }

    pub fn protect(data: &[u8]) -> Result<Vec<u8>> {
        let mut input = data.to_vec();
        let inb = CRYPT_INTEGER_BLOB {
            cbData: input.len() as u32,
            pbData: input.as_mut_ptr(),
        };
        let mut out = CRYPT_INTEGER_BLOB {
            cbData: 0,
            pbData: std::ptr::null_mut(),
        };
        // SAFETY: valid input blob; out is filled by the API.
        let ok = unsafe {
            CryptProtectData(
                &inb,
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut out,
            )
        };
        if ok == 0 {
            bail!(
                "DPAPI encryption failed: {}",
                std::io::Error::last_os_error()
            );
        }
        Ok(take(out))
    }

    pub fn unprotect(data: &[u8]) -> Result<Vec<u8>> {
        let mut input = data.to_vec();
        let inb = CRYPT_INTEGER_BLOB {
            cbData: input.len() as u32,
            pbData: input.as_mut_ptr(),
        };
        let mut out = CRYPT_INTEGER_BLOB {
            cbData: 0,
            pbData: std::ptr::null_mut(),
        };
        // SAFETY: valid input blob; out is filled by the API.
        let ok = unsafe {
            CryptUnprotectData(
                &inb,
                std::ptr::null_mut(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut out,
            )
        };
        if ok == 0 {
            bail!("encrypted by another Windows user or machine");
        }
        Ok(take(out))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn roundtrip() {
        let e = super::encrypt("hello wörld").unwrap();
        assert!(!e.contains("hello"));
        assert_eq!(super::decrypt(&e).unwrap(), "hello wörld");
        assert_eq!(super::decrypt("b64:aGk=").unwrap(), "hi");
        assert!(super::decrypt("zzz").is_err());
    }
}
