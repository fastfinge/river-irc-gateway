//! Session tokens: how an IRC client proves which persona it is.
//!
//! A token is minted here, shown to the operator exactly once, and stored only
//! as a SHA-256 digest. It is *not* a River key: it authenticates a connection
//! to this gateway, and the gateway then signs River messages with the
//! persona's own River identity. Losing a token leaks gateway access, not the
//! River identity — but the River identity token (a separate thing, see the
//! `identity` subcommands) *is* the key, and is never stored here.

use std::path::Path;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

/// Prefix so a leaked token is recognisable in a log or a paste.
pub const TOKEN_PREFIX: &str = "rirc_";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenEntry {
    pub id: String,
    pub label: String,
    pub persona: String,
    /// Hex SHA-256 of the token. The token itself is never written to disk.
    pub hash: String,
    pub created: String,
    #[serde(default)]
    pub last_used: Option<String>,
    #[serde(default)]
    pub revoked: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TokenStore {
    #[serde(default)]
    pub tokens: Vec<TokenEntry>,
}

impl TokenStore {
    pub fn load(path: &Path) -> Result<Self> {
        match std::fs::read_to_string(path) {
            Ok(text) => {
                let store: TokenStore = serde_json::from_str(&text)
                    .with_context(|| format!("parsing token store {}", path.display()))?;
                Ok(store)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e).with_context(|| format!("reading token store {}", path.display())),
        }
    }

    /// Write with 0600 from the moment of creation (never a window where the
    /// digests are world-readable).
    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let text = serde_json::to_string_pretty(self)?;
        let tmp = path.with_extension("json.tmp");
        {
            use std::io::Write;
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut f = opts.open(&tmp)?;
            f.write_all(text.as_bytes())?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, path)?;
        Ok(())
    }

    /// Mint a token for `persona`. Returns the one and only copy of the
    /// plaintext.
    pub fn mint(&mut self, persona: &str, label: &str) -> Result<String> {
        let token = generate_token()?;
        let entry = TokenEntry {
            id: random_id()?,
            label: label.to_string(),
            persona: persona.to_string(),
            hash: hash_token(&token),
            created: now_iso8601(),
            last_used: None,
            revoked: false,
        };
        self.tokens.push(entry);
        Ok(token)
    }

    pub fn revoke(&mut self, id: &str) -> bool {
        match self.tokens.iter_mut().find(|t| t.id == id) {
            Some(t) => {
                if t.revoked {
                    false
                } else {
                    t.revoked = true;
                    true
                }
            }
            None => false,
        }
    }

    /// Look up a presented token. The comparison is constant-time over the
    /// digests and every entry is checked, so timing does not reveal which
    /// entry matched.
    pub fn verify(&self, presented: &str) -> Option<TokenEntry> {
        let digest = hash_token(presented);
        let mut found: Option<TokenEntry> = None;
        for entry in &self.tokens {
            let matches: bool = entry.hash.as_bytes().ct_eq(digest.as_bytes()).into();
            if matches && !entry.revoked && found.is_none() {
                found = Some(entry.clone());
            }
        }
        found
    }

    pub fn touch(&mut self, id: &str) {
        if let Some(t) = self.tokens.iter_mut().find(|t| t.id == id) {
            t.last_used = Some(now_iso8601());
        }
    }

    pub fn for_persona(&self, persona: &str) -> Vec<&TokenEntry> {
        self.tokens
            .iter()
            .filter(|t| t.persona == persona && !t.revoked)
            .collect()
    }
}

pub fn hash_token(token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    hex(&hasher.finalize())
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// `rirc_` + 64 hex characters of OS randomness.
pub fn generate_token() -> Result<String> {
    let mut buf = [0u8; 32];
    getrandom::getrandom(&mut buf)
        .map_err(|e| anyhow::anyhow!("no OS randomness available: {e}"))?;
    Ok(format!("{}{}", TOKEN_PREFIX, hex(&buf)))
}

fn random_id() -> Result<String> {
    let mut buf = [0u8; 6];
    getrandom::getrandom(&mut buf)
        .map_err(|e| anyhow::anyhow!("no OS randomness available: {e}"))?;
    Ok(hex(&buf))
}

pub fn now_iso8601() -> String {
    // Seconds since the epoch, formatted by hand: a date library would be the
    // only reason to pull chrono in, and this string is for humans.
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format_epoch(secs)
}

/// Civil date from a Unix timestamp (Howard Hinnant's days-from-civil,
/// inverted). UTC.
pub fn format_epoch(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };

    format!("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z", y, m, d, h, mi, s)
}

/// A filesystem-safe timestamp for filenames.
pub fn timestamp_slug() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format_epoch(secs)
        .replace(':', "")
        .replace('T', "-")
        .replace('Z', "")
}

/// Create a directory only the owner can read. River identity keys live under
/// these, so 0700 (not just 0755) is the point.
pub fn secure_dir(path: &Path) -> Result<()> {
    if !path.exists() {
        std::fs::create_dir_all(path).with_context(|| format!("creating {}", path.display()))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(path)?.permissions();
        if perms.mode() & 0o077 != 0 {
            perms.set_mode(0o700);
            std::fs::set_permissions(path, perms)?;
        }
    }
    Ok(())
}

/// Read a River identity token from a file, refusing anything that does not
/// look like one. The error text matters: this is the step where a user most
/// often pastes the wrong thing.
pub fn read_identity_token(path: &Path) -> Result<String> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("reading identity token from {}", path.display()))?;
    extract_identity_token(&text).ok_or_else(|| {
        anyhow::anyhow!(
            "{} does not contain a River identity token (expected a block starting \
             `-----BEGIN RIVER IDENTITY-----`). In River, open the room, click \
             \"Back up identity\" and save the whole block, header and footer included.",
            path.display()
        )
    })
}

/// Pull the armored block out of surrounding text, so a token pasted with a
/// greeting, quotes or a signature still works.
pub fn extract_identity_token(text: &str) -> Option<String> {
    const BEGIN: &str = "-----BEGIN RIVER IDENTITY-----";
    const END: &str = "-----END RIVER IDENTITY-----";
    let start = text.find(BEGIN)?;
    let after = &text[start + BEGIN.len()..];
    let end = after.find(END)?;
    let body: String = after[..end]
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    if body.is_empty() {
        return None;
    }
    Some(format!("{}\n{}\n{}", BEGIN, body, END))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mint_and_verify_round_trip() {
        let mut store = TokenStore::default();
        let token = store.mint("sam", "framework").unwrap();
        assert!(token.starts_with(TOKEN_PREFIX));
        assert_eq!(token.len(), TOKEN_PREFIX.len() + 64);
        let found = store.verify(&token).expect("verifies");
        assert_eq!(found.persona, "sam");
        assert_eq!(found.label, "framework");
    }

    #[test]
    fn tokens_are_unique() {
        let mut store = TokenStore::default();
        let a = store.mint("sam", "one").unwrap();
        let b = store.mint("sam", "two").unwrap();
        assert_ne!(a, b);
    }

    #[test]
    fn wrong_token_does_not_verify() {
        let mut store = TokenStore::default();
        store.mint("sam", "x").unwrap();
        assert!(store.verify("rirc_0000").is_none());
        assert!(store.verify("").is_none());
    }

    #[test]
    fn revoked_token_does_not_verify() {
        let mut store = TokenStore::default();
        let token = store.mint("sam", "x").unwrap();
        let id = store.tokens[0].id.clone();
        assert!(store.revoke(&id));
        assert!(!store.revoke(&id), "second revoke reports no change");
        assert!(store.verify(&token).is_none());
    }

    #[test]
    fn revoke_unknown_id_is_false() {
        let mut store = TokenStore::default();
        assert!(!store.revoke("nope"));
    }

    #[test]
    fn store_round_trips_through_a_file_with_owner_only_permissions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tokens.json");
        let mut store = TokenStore::default();
        let token = store.mint("sam", "framework").unwrap();
        store.save(&path).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "token store must not be group/world readable");
        }

        let reloaded = TokenStore::load(&path).unwrap();
        assert_eq!(reloaded.verify(&token).unwrap().persona, "sam");
        let raw = std::fs::read_to_string(&path).unwrap();
        assert!(!raw.contains(&token), "plaintext token must never hit disk");
    }

    #[test]
    fn missing_store_loads_as_empty() {
        let dir = tempfile::tempdir().unwrap();
        let store = TokenStore::load(&dir.path().join("nope.json")).unwrap();
        assert!(store.tokens.is_empty());
    }

    #[test]
    fn format_epoch_matches_known_dates() {
        assert_eq!(format_epoch(0), "1970-01-01T00:00:00Z");
        assert_eq!(format_epoch(1_700_000_000), "2023-11-14T22:13:20Z");
        // A leap day, to catch an off-by-one in the civil-date maths.
        assert_eq!(format_epoch(1_709_164_800), "2024-02-29T00:00:00Z");
    }

    #[test]
    fn extracts_a_token_from_noisy_text() {
        let text = "Here you go Sam:\n\n\
            -----BEGIN RIVER IDENTITY-----\n\
            abcdefgh\n\
            ijklmnop\n\
            -----END RIVER IDENTITY-----\n\n\
            thanks!\n";
        let token = extract_identity_token(text).unwrap();
        assert_eq!(
            token,
            "-----BEGIN RIVER IDENTITY-----\nabcdefghijklmnop\n-----END RIVER IDENTITY-----"
        );
    }

    #[test]
    fn rejects_text_that_is_not_a_token() {
        assert!(extract_identity_token("hello").is_none());
        assert!(extract_identity_token(
            "-----BEGIN RIVER IDENTITY-----\n-----END RIVER IDENTITY-----"
        )
        .is_none());
    }

    #[test]
    fn read_identity_token_explains_itself_on_bad_input() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.txt");
        std::fs::write(&path, "not a token").unwrap();
        let err = read_identity_token(&path).unwrap_err().to_string();
        assert!(err.contains("Back up identity"), "got: {err}");
    }

    #[test]
    fn secure_dir_sets_0700() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("keys");
        secure_dir(&target).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&target).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o700);
        }
    }

    #[test]
    fn hashing_is_stable_and_case_sensitive() {
        assert_eq!(hash_token("abc"), hash_token("abc"));
        assert_ne!(hash_token("abc"), hash_token("ABC"));
        assert_eq!(hash_token("abc").len(), 64);
    }

    #[test]
    fn for_persona_filters_and_skips_revoked() {
        let mut store = TokenStore::default();
        store.mint("sam", "a").unwrap();
        store.mint("mom", "b").unwrap();
        let id = store.tokens[0].id.clone();
        assert_eq!(store.for_persona("sam").len(), 1);
        store.revoke(&id);
        assert_eq!(store.for_persona("sam").len(), 0);
        assert_eq!(store.for_persona("mom").len(), 1);
    }
}
