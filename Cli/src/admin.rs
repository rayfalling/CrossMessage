//! Loopback-only admin client used by `cmctl`.
//!
//! Wire contract with the Hub (protocol v2 §14):
//!
//! | Method | Path | JSON body |
//! | ------ | ---- | --------- |
//! | GET | `/_admin/agents` | — |
//! | POST | `/_admin/reload` | `{"checksum":"<sha256 hex of the config>"}` |
//! | POST | `/_admin/kick` | `{"target":"<address|uuid>"}` |
//! | POST | `/_admin/unkick` | `{"target":"<address|uuid>"}` |
//! | POST | `/_admin/release` | `{"target":"<address|uuid>"}` |
//! | POST | `/_admin/reissue-session` | `{"target":"<address|uuid>"}` |
//! | POST | `/_admin/reset-session` | `{"target":"<address|uuid>"}` |
//! | POST | `/_admin/move` | `{"target":…,"machine":…,"harness":…,"name":…}` |
//!
//! Every call carries `Authorization: Bearer <admin.secret>`. Redirects are
//! disabled and system proxies are bypassed so the secret can never be sent to
//! a non-loopback host.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use reqwest::Url;
use reqwest::blocking::Client;
use reqwest::redirect::Policy;
use serde_json::{Value, json};

/// Operations `cmctl` needs from the Hub. Implemented by [`AdminClient`] and
/// by test doubles.
pub trait Admin {
    fn agents(&self) -> Result<String> {
        bail!("the admin backend does not support listing agents")
    }

    fn reload(&self, checksum: &str) -> Result<String>;

    fn kick(&self, target: &str) -> Result<String> {
        let _ = target;
        bail!("the admin backend does not support kick")
    }

    fn unkick(&self, target: &str) -> Result<String> {
        let _ = target;
        bail!("the admin backend does not support unkick")
    }

    fn release(&self, target: &str) -> Result<String> {
        let _ = target;
        bail!("the admin backend does not support release")
    }

    fn reissue_session(&self, target: &str) -> Result<String> {
        let _ = target;
        bail!("the admin backend does not support reissue-session")
    }

    fn reset_session(&self, target: &str) -> Result<String> {
        let _ = target;
        bail!("the admin backend does not support reset-session")
    }

    fn move_agent(
        &self,
        target: &str,
        machine: &str,
        harness: &str,
        name: Option<&str>,
    ) -> Result<String> {
        let _ = (target, machine, harness, name);
        bail!("the admin backend does not support move")
    }
}

/// Blocking HTTP client for the loopback admin surface.
pub struct AdminClient {
    base: Url,
    secret: String,
    client: Client,
}

impl AdminClient {
    pub fn new(hub: &str, secret: String) -> Result<Self> {
        let base = validate_hub_url(hub)?;
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .redirect(Policy::none())
            .no_proxy()
            .build()
            .context("building the admin HTTP client")?;
        Ok(Self {
            base,
            secret,
            client,
        })
    }

    fn endpoint(&self, path: &str) -> Url {
        let mut url = self.base.clone();
        url.set_path(path);
        url.set_query(None);
        url.set_fragment(None);
        url
    }

    fn get(&self, path: &str) -> Result<String> {
        self.send(reqwest::Method::GET, path, None)
    }

    fn post(&self, path: &str, body: Value) -> Result<String> {
        self.send(reqwest::Method::POST, path, Some(body))
    }

    fn send(&self, method: reqwest::Method, path: &str, body: Option<Value>) -> Result<String> {
        let url = self.endpoint(path);
        let mut request = self.client.request(method, url).bearer_auth(&self.secret);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request
            .send()
            .with_context(|| format!("calling the hub at {path}"))?;
        let status = response.status();
        let text = response.text().unwrap_or_default();
        if !status.is_success() {
            bail!(
                "hub returned HTTP {status} for {path}: {}",
                truncate(&text, 2000)
            );
        }
        Ok(text)
    }
}

impl Admin for AdminClient {
    fn agents(&self) -> Result<String> {
        self.get("/_admin/agents")
    }

    fn reload(&self, checksum: &str) -> Result<String> {
        self.post("/_admin/reload", json!({ "checksum": checksum }))
    }

    fn kick(&self, target: &str) -> Result<String> {
        self.post("/_admin/kick", json!({ "target": target }))
    }

    fn unkick(&self, target: &str) -> Result<String> {
        self.post("/_admin/unkick", json!({ "target": target }))
    }

    fn release(&self, target: &str) -> Result<String> {
        self.post("/_admin/release", json!({ "target": target }))
    }

    fn reissue_session(&self, target: &str) -> Result<String> {
        self.post("/_admin/reissue-session", json!({ "target": target }))
    }

    fn reset_session(&self, target: &str) -> Result<String> {
        self.post("/_admin/reset-session", json!({ "target": target }))
    }

    fn move_agent(
        &self,
        target: &str,
        machine: &str,
        harness: &str,
        name: Option<&str>,
    ) -> Result<String> {
        let mut body = json!({
            "target": target,
            "machine": machine,
            "harness": harness,
        });
        if let Some(name) = name {
            body["name"] = Value::String(name.to_string());
        }
        self.post("/_admin/move", body)
    }
}

/// Validate `--hub`: http(s), no credentials/query/fragment/path, and a
/// loopback host (`127.0.0.0/8`, `::1`, or `localhost`).
pub fn validate_hub_url(raw: &str) -> Result<Url> {
    let url = Url::parse(raw).with_context(|| format!("invalid --hub URL {raw:?}"))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        bail!("--hub must use http or https");
    }
    if !url.username().is_empty() || url.password().is_some() {
        bail!("--hub must not embed credentials");
    }
    if url.query().is_some() || url.fragment().is_some() {
        bail!("--hub must not include a query or fragment");
    }
    if !url.path().is_empty() && url.path() != "/" {
        bail!("--hub must be an origin such as http://127.0.0.1:8787");
    }
    let host = url
        .host_str()
        .ok_or_else(|| anyhow::anyhow!("--hub must name a host"))?;
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback());
    if !loopback {
        bail!("refusing non-loopback --hub {raw:?}; cmctl only talks to a local hub");
    }
    Ok(url)
}

fn truncate(text: &str, limit: usize) -> String {
    let trimmed = text.trim();
    if trimmed.chars().count() <= limit {
        return trimmed.to_string();
    }
    let mut result: String = trimmed.chars().take(limit).collect();
    result.push_str("...");
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_loopback_hub_urls() {
        for url in [
            "http://127.0.0.1:8787",
            "http://127.0.0.1:8787/",
            "https://localhost:8787",
            "http://[::1]:8787",
        ] {
            assert!(validate_hub_url(url).is_ok(), "{url}");
        }
    }

    #[test]
    fn rejects_non_loopback_hub_urls() {
        for url in [
            "http://192.168.1.10:8787",
            "http://10.0.0.1:8787",
            "http://example.com:8787",
            "http://localhost.evil.com:8787",
            "http://0.0.0.0:8787",
            "http://[2001:db8::1]:8787",
        ] {
            assert!(validate_hub_url(url).is_err(), "{url}");
        }
    }

    #[test]
    fn rejects_credentials_paths_and_bad_schemes() {
        for url in [
            "ftp://127.0.0.1:8787",
            "http://user:secret@127.0.0.1:8787",
            "http://127.0.0.1:8787/admin",
            "http://127.0.0.1:8787/?x=1",
            "file:///tmp/hub",
        ] {
            assert!(validate_hub_url(url).is_err(), "{url}");
        }
    }

    #[test]
    fn admin_client_requires_loopback() {
        assert!(AdminClient::new("http://198.51.100.7:8787", "secret".into()).is_err());
    }

    #[test]
    fn reload_posts_the_bearer_secret_and_checksum() {
        use std::io::{BufRead, BufReader, Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());

            let mut request_line = String::new();
            reader.read_line(&mut request_line).unwrap();
            assert!(
                request_line.starts_with("POST /_admin/reload "),
                "{request_line}"
            );

            let mut authorization = None;
            let mut content_length = 0usize;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let line = line.trim_end();
                if line.is_empty() {
                    break;
                }
                let Some((name, value)) = line.split_once(':') else {
                    continue;
                };
                match name.trim().to_ascii_lowercase().as_str() {
                    "authorization" => authorization = Some(value.trim().to_string()),
                    "content-length" => content_length = value.trim().parse().unwrap(),
                    _ => {}
                }
            }
            assert_eq!(authorization.as_deref(), Some("Bearer s3cret"));

            let mut body = vec![0u8; content_length];
            reader.read_exact(&mut body).unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["checksum"], "abc");

            let response_body = "{\"status\":\"ok\"}";
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response_body}",
                response_body.len()
            )
            .unwrap();
        });

        let client = AdminClient::new(&format!("http://{address}"), "s3cret".to_string()).unwrap();
        assert_eq!(client.reload("abc").unwrap(), "{\"status\":\"ok\"}");
        server.join().unwrap();
    }
}
