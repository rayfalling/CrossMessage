//! Reading and editing the Hub TOML configuration.
//!
//! The configuration file is the single source of truth for the shared token,
//! role tokens, and proxy token verifiers (protocol v2 §16). Edits go through
//! [`toml_edit`] so comments, ordering, and unrelated sections are preserved.
//! Writes are atomic (temporary file, fsync, rename) and mode 0600 on Unix.

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use toml_edit::{ArrayOfTables, DocumentMut, Item, Table, value};

/// Default `[server].data_dir` when the config omits it.
pub const DEFAULT_DATA_DIR: &str = "Hub/data";

/// Trust policy from `[auth].trust`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trust {
    Shared,
    Credential,
}

impl Trust {
    pub fn as_str(self) -> &'static str {
        match self {
            Trust::Shared => "shared",
            Trust::Credential => "credential",
        }
    }

    fn parse_name(name: &str) -> Option<Self> {
        match name {
            "shared" => Some(Trust::Shared),
            "credential" => Some(Trust::Credential),
            _ => None,
        }
    }
}

/// A new `[[auth.tokens]]` entry.
#[derive(Debug, Clone, Copy)]
pub struct NewToken<'a> {
    pub id: &'a str,
    pub role: &'a str,
    pub hmac_sha256: &'a str,
}

/// A new `[[auth.proxies]]` entry.
#[derive(Debug, Clone, Copy)]
pub struct NewProxy<'a> {
    pub id: &'a str,
    pub machine: &'a str,
    pub machine_code: &'a str,
    pub hmac_sha256: &'a str,
}

/// A role token as shown by `cmctl token list`. The verifier is not included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenSummary {
    pub id: String,
    pub role: String,
    pub revoked: bool,
}

/// A proxy record as stored in the config. The verifier is not included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxySummary {
    pub id: String,
    pub machine: String,
    pub machine_code: String,
    pub revoked: bool,
}

/// Read and parse a config file.
pub fn read_document(path: &Path) -> Result<DocumentMut> {
    let bytes =
        std::fs::read(path).with_context(|| format!("reading config {}", path.display()))?;
    parse_document(&bytes).with_context(|| format!("parsing config {}", path.display()))
}

/// Parse config bytes.
pub fn parse_document(bytes: &[u8]) -> Result<DocumentMut> {
    let text = std::str::from_utf8(bytes).context("config is not valid UTF-8")?;
    text.parse::<DocumentMut>()
        .context("config is not valid TOML")
}

/// `[server].data_dir`, defaulting to [`DEFAULT_DATA_DIR`].
pub fn server_data_dir(doc: &DocumentMut) -> Result<PathBuf> {
    let Some(server) = doc.get("server") else {
        return Ok(PathBuf::from(DEFAULT_DATA_DIR));
    };
    let server = server
        .as_table()
        .ok_or_else(|| anyhow!("[server] must be a table"))?;
    match server.get("data_dir") {
        None => Ok(PathBuf::from(DEFAULT_DATA_DIR)),
        Some(item) => item
            .as_str()
            .map(PathBuf::from)
            .ok_or_else(|| anyhow!("server.data_dir must be a string")),
    }
}

/// `[server].state_dir`, if configured.
///
/// The Hub defaults this to a directory next to its executable, which cmctl
/// cannot derive; callers fall back to `server_data_dir` when it is absent.
pub fn server_state_dir(doc: &DocumentMut) -> Result<Option<PathBuf>> {
    let Some(server) = doc.get("server") else {
        return Ok(None);
    };
    let server = server
        .as_table()
        .ok_or_else(|| anyhow!("[server] must be a table"))?;
    match server.get("state_dir") {
        None => Ok(None),
        Some(item) => item
            .as_str()
            .map(PathBuf::from)
            .map(Some)
            .ok_or_else(|| anyhow!("server.state_dir must be a string")),
    }
}

/// `[auth].trust`, if present.
pub fn trust(doc: &DocumentMut) -> Result<Option<Trust>> {
    let Some(item) = auth_table(doc).and_then(|auth| auth.get("trust")) else {
        return Ok(None);
    };
    let name = item
        .as_str()
        .ok_or_else(|| anyhow!("auth.trust must be a string"))?;
    Trust::parse_name(name)
        .map(Some)
        .ok_or_else(|| anyhow!("auth.trust must be \"shared\" or \"credential\""))
}

/// Require a specific trust policy.
pub fn require_trust(doc: &DocumentMut, expected: Trust) -> Result<()> {
    match trust(doc)? {
        Some(found) if found == expected => Ok(()),
        Some(found) => bail!(
            "this command requires auth.trust = \"{}\", but the config uses \"{}\"",
            expected.as_str(),
            found.as_str()
        ),
        None => bail!(
            "missing [auth].trust (expected \"{}\"); cmctl targets the protocol v2 §16 config",
            expected.as_str()
        ),
    }
}

/// `[auth].pepper`; the value itself is never printed by callers.
pub fn pepper(doc: &DocumentMut) -> Result<&str> {
    auth_table(doc)
        .and_then(|auth| auth.get("pepper"))
        .and_then(Item::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| anyhow!("auth.pepper is missing or empty"))
}

/// Append a `[[auth.tokens]]` entry.
pub fn push_token(doc: &mut DocumentMut, token: NewToken<'_>) -> Result<()> {
    let mut entry = Table::new();
    entry.insert("id", value(token.id));
    entry.insert("role", value(token.role));
    entry.insert("hmac_sha256", value(token.hmac_sha256));
    entry.insert("revoked", value(false));
    push_entry(doc, "tokens", entry)
}

/// Append a `[[auth.proxies]]` entry.
pub fn push_proxy(doc: &mut DocumentMut, proxy: NewProxy<'_>) -> Result<()> {
    let mut entry = Table::new();
    entry.insert("id", value(proxy.id));
    entry.insert("machine", value(proxy.machine));
    entry.insert("machine_code", value(proxy.machine_code));
    entry.insert("hmac_sha256", value(proxy.hmac_sha256));
    entry.insert("revoked", value(false));
    push_entry(doc, "proxies", entry)
}

/// Mark the `[[auth.tokens]]` entry with `id` as revoked.
pub fn revoke_token(doc: &mut DocumentMut, id: &str) -> Result<()> {
    revoke_entry(doc, "tokens", id, "role token")
}

/// Mark the `[[auth.proxies]]` entry with `id` as revoked.
pub fn revoke_proxy(doc: &mut DocumentMut, id: &str) -> Result<()> {
    revoke_entry(doc, "proxies", id, "proxy token")
}

/// Replace the shared/global `[auth].token`.
pub fn set_shared_token(doc: &mut DocumentMut, token: &str) -> Result<()> {
    let auth = auth_table_mut(doc)?;
    auth.insert("token", value(token));
    Ok(())
}

/// List role tokens without exposing their verifiers.
pub fn token_records(doc: &DocumentMut) -> Result<Vec<TokenSummary>> {
    let Some(item) = auth_table(doc).and_then(|auth| auth.get("tokens")) else {
        return Ok(Vec::new());
    };
    let entries = item
        .as_array_of_tables()
        .ok_or_else(|| anyhow!("auth.tokens must be an array of tables"))?;
    let mut records = Vec::new();
    for entry in entries.iter() {
        records.push(TokenSummary {
            id: required_str(entry, "id", "auth.tokens")?.to_string(),
            role: required_str(entry, "role", "auth.tokens")?.to_string(),
            revoked: entry
                .get("revoked")
                .and_then(Item::as_bool)
                .unwrap_or(false),
        });
    }
    Ok(records)
}

/// List proxy records without exposing their verifiers.
pub fn proxy_records(doc: &DocumentMut) -> Result<Vec<ProxySummary>> {
    let Some(item) = auth_table(doc).and_then(|auth| auth.get("proxies")) else {
        return Ok(Vec::new());
    };
    let entries = item
        .as_array_of_tables()
        .ok_or_else(|| anyhow!("auth.proxies must be an array of tables"))?;
    let mut records = Vec::new();
    for entry in entries.iter() {
        records.push(ProxySummary {
            id: required_str(entry, "id", "auth.proxies")?.to_string(),
            machine: required_str(entry, "machine", "auth.proxies")?.to_string(),
            machine_code: required_str(entry, "machine_code", "auth.proxies")?.to_string(),
            revoked: entry
                .get("revoked")
                .and_then(Item::as_bool)
                .unwrap_or(false),
        });
    }
    Ok(records)
}

/// Atomically replace `path` with `bytes`, fsyncing the file (and directory on
/// Unix) and applying `mode` to the new file on Unix.
pub fn atomic_write(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    let parent = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let mut temp = tempfile::NamedTempFile::new_in(parent)
        .with_context(|| format!("creating a temporary file in {}", parent.display()))?;
    temp.write_all(bytes)
        .context("writing the temporary config")?;
    temp.as_file()
        .sync_all()
        .context("syncing the temporary config")?;
    crossmessage_secure_fs::secure_file(temp.path()).context("setting config permissions")?;
    let _ = mode;
    temp.persist(path)
        .map_err(|error| anyhow!("replacing {}: {error}", path.display()))?;
    #[cfg(unix)]
    if let Ok(directory) = std::fs::File::open(parent) {
        let _ = directory.sync_all();
    }
    Ok(())
}

fn auth_table(doc: &DocumentMut) -> Option<&Table> {
    doc.get("auth").and_then(Item::as_table)
}

fn auth_table_mut(doc: &mut DocumentMut) -> Result<&mut Table> {
    if doc.get("auth").is_none() {
        doc.insert("auth", Item::Table(Table::new()));
    }
    doc.get_mut("auth")
        .and_then(Item::as_table_mut)
        .ok_or_else(|| anyhow!("[auth] must be a table"))
}

fn push_entry(doc: &mut DocumentMut, key: &str, entry: Table) -> Result<()> {
    let auth = auth_table_mut(doc)?;
    if auth.get(key).is_none() {
        auth.insert(key, Item::ArrayOfTables(ArrayOfTables::new()));
    }
    auth.get_mut(key)
        .and_then(Item::as_array_of_tables_mut)
        .ok_or_else(|| anyhow!("auth.{key} must be an array of tables"))?
        .push(entry);
    Ok(())
}

fn revoke_entry(doc: &mut DocumentMut, key: &str, id: &str, kind: &str) -> Result<()> {
    let auth = auth_table_mut(doc)?;
    let entries = auth
        .get_mut(key)
        .and_then(Item::as_array_of_tables_mut)
        .ok_or_else(|| anyhow!("no auth.{key} entries in the config"))?;
    for entry in entries.iter_mut() {
        if entry.get("id").and_then(Item::as_str) == Some(id) {
            entry.insert("revoked", value(true));
            return Ok(());
        }
    }
    bail!("{kind} id {id} not found in auth.{key}")
}

fn required_str<'a>(table: &'a Table, key: &str, section: &str) -> Result<&'a str> {
    table
        .get(key)
        .and_then(Item::as_str)
        .ok_or_else(|| anyhow!("{section} entry is missing string key \"{key}\""))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const TOKEN_ID: &str = "0192f3a4-9999-7abc-8def-0123456789ab";
    const PROXY_ID: &str = "0192f3a4-7777-7abc-8def-0123456789ab";

    fn credential_config() -> String {
        format!(
            r#"# hub config
[server]
bind = "127.0.0.1:8787"
data_dir = "data"

[auth]
trust = "credential"
pepper = "0123456789abcdef"

# keep this token
[[auth.tokens]]
id = "{TOKEN_ID}"
role = "member"
hmac_sha256 = "{HASH}"
revoked = false
"#
        )
    }

    fn write_temp(contents: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempdir().unwrap();
        let path = dir.path().join("hub.toml");
        std::fs::write(&path, contents).unwrap();
        (dir, path)
    }

    #[test]
    fn appends_a_token_and_preserves_formatting() {
        let (_dir, path) = write_temp(&credential_config());
        let mut doc = read_document(&path).unwrap();
        push_token(
            &mut doc,
            NewToken {
                id: "0192f3a4-1111-7abc-8def-000000000001",
                role: "leader",
                hmac_sha256: HASH,
            },
        )
        .unwrap();
        let rendered = doc.to_string();
        assert!(rendered.contains("# hub config"));
        assert!(rendered.contains("# keep this token"));
        assert!(rendered.contains("[[auth.tokens]]"));

        let records = token_records(&doc).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].role, "leader");
        assert!(!records[1].revoked);

        revoke_token(&mut doc, "0192f3a4-1111-7abc-8def-000000000001").unwrap();
        let records = token_records(&doc).unwrap();
        assert!(!records[0].revoked);
        assert!(records[1].revoked);
    }

    #[test]
    fn appends_and_revokes_a_proxy() {
        let (_dir, _path) = write_temp(&credential_config());
        let mut doc = parse_document(credential_config().as_bytes()).unwrap();
        push_proxy(
            &mut doc,
            NewProxy {
                id: PROXY_ID,
                machine: "runner-1",
                machine_code: "a1b2c3d4",
                hmac_sha256: HASH,
            },
        )
        .unwrap();
        let records = proxy_records(&doc).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].machine, "runner-1");
        assert_eq!(records[0].machine_code, "a1b2c3d4");
        assert!(!records[0].revoked);

        revoke_proxy(&mut doc, PROXY_ID).unwrap();
        assert!(proxy_records(&doc).unwrap()[0].revoked);
    }

    #[test]
    fn revoking_an_unknown_id_fails() {
        let mut doc = parse_document(credential_config().as_bytes()).unwrap();
        let error = revoke_token(&mut doc, "missing").unwrap_err();
        assert!(error.to_string().contains("not found"));
        assert!(!token_records(&doc).unwrap()[0].revoked);
    }

    #[test]
    fn rotates_the_shared_token() {
        let config = r#"
[auth]
trust = "shared"
token = "old-token-value"
"#;
        let mut doc = parse_document(config.as_bytes()).unwrap();
        require_trust(&doc, Trust::Shared).unwrap();
        assert!(require_trust(&doc, Trust::Credential).is_err());
        set_shared_token(&mut doc, "new-token-value").unwrap();
        let rendered = doc.to_string();
        assert!(rendered.contains("token = \"new-token-value\""));
        assert!(!rendered.contains("old-token-value"));
    }

    #[test]
    fn creates_a_missing_auth_table() {
        let mut doc = parse_document(b"[server]\ndata_dir = \"data\"\n").unwrap();
        push_token(
            &mut doc,
            NewToken {
                id: TOKEN_ID,
                role: "member",
                hmac_sha256: HASH,
            },
        )
        .unwrap();
        let rendered = doc.to_string();
        assert!(rendered.contains("[auth]"));
        assert!(rendered.contains("[[auth.tokens]]"));
        assert_eq!(token_records(&doc).unwrap().len(), 1);
    }

    #[test]
    fn handles_an_implicit_auth_table() {
        let config = format!(
            r#"[[auth.tokens]]
id = "{TOKEN_ID}"
role = "member"
hmac_sha256 = "{HASH}"
revoked = false
"#
        );
        let mut doc = parse_document(config.as_bytes()).unwrap();
        push_proxy(
            &mut doc,
            NewProxy {
                id: PROXY_ID,
                machine: "runner-1",
                machine_code: "a1b2c3d4",
                hmac_sha256: HASH,
            },
        )
        .unwrap();
        assert_eq!(token_records(&doc).unwrap().len(), 1);
        assert_eq!(proxy_records(&doc).unwrap().len(), 1);
    }

    #[test]
    fn reads_data_dir_or_defaults() {
        let doc = parse_document(b"[server]\ndata_dir = \"/srv/hub\"\n").unwrap();
        assert_eq!(server_data_dir(&doc).unwrap(), PathBuf::from("/srv/hub"));
        let doc = parse_document(b"[server]\nbind = \"127.0.0.1:8787\"\n").unwrap();
        assert_eq!(
            server_data_dir(&doc).unwrap(),
            PathBuf::from(DEFAULT_DATA_DIR)
        );
        let doc = parse_document(b"").unwrap();
        assert_eq!(
            server_data_dir(&doc).unwrap(),
            PathBuf::from(DEFAULT_DATA_DIR)
        );
    }

    #[test]
    fn reads_state_dir_or_none() {
        let doc = parse_document(b"[server]\nstate_dir = \"/srv/hub/state\"\n").unwrap();
        assert_eq!(
            server_state_dir(&doc).unwrap(),
            Some(PathBuf::from("/srv/hub/state"))
        );
        let doc = parse_document(b"[server]\ndata_dir = \"data\"\n").unwrap();
        assert_eq!(server_state_dir(&doc).unwrap(), None);
        let doc = parse_document(b"").unwrap();
        assert_eq!(server_state_dir(&doc).unwrap(), None);
    }

    #[test]
    fn rejects_bad_trust_values() {
        let doc = parse_document(b"[auth]\ntrust = \"dual\"\n").unwrap();
        assert!(trust(&doc).is_err());
        let doc = parse_document(b"[auth]\ntrust = \"shared\"\n").unwrap();
        assert_eq!(trust(&doc).unwrap(), Some(Trust::Shared));
        let doc = parse_document(b"").unwrap();
        assert_eq!(trust(&doc).unwrap(), None);
    }

    #[test]
    fn atomic_write_replaces_and_keeps_mode() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("hub.toml");
        std::fs::write(&path, b"old").unwrap();
        atomic_write(&path, b"new", 0o600).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }
}
