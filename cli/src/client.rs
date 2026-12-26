use reqwest::{Method, Url, blocking::Client};
use serde_json::{Value, json};
use std::{io::Read, time::Duration};

pub type Result<T = Value> = std::result::Result<T, Value>;

pub fn invalid(message: &str) -> Value {
    json!({"code":"invalid_argument","error":message})
}

pub fn id(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
        Err(invalid(
            "Expected an identifier of 1–256 bytes without control characters",
        ))
    } else {
        Ok(())
    }
}

pub struct Api {
    pub base: Url,
    client: Client,
    pub(crate) authenticated: bool,
    pub dry_run: bool,
}

impl Api {
    pub fn new(base: &str, dry_run: bool) -> Result<Self> {
        let bad_url =
            || invalid("Use an HTTP(S) broker URL without credentials, query or fragment");
        let base = Url::parse(base).map_err(|_| bad_url())?;
        if !matches!(base.scheme(), "http" | "https")
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
        {
            return Err(bad_url());
        }
        let mut headers = reqwest::header::HeaderMap::new();
        let credential = std::env::var_os("SPOOLTAIL_OPERATOR_TOKEN_FILE");
        if let Some(path) = &credential {
            let local = base.host_str().is_some_and(|host| {
                matches!(host, "localhost" | "[::1]")
                    || host
                        .parse::<std::net::Ipv4Addr>()
                        .is_ok_and(|ip| ip.is_loopback())
            });
            if !local && base.scheme() != "https" {
                return Err(invalid("Operator credentials require HTTPS or loopback"));
            }
            let raw = std::fs::read_to_string(path)
                .map_err(|_| invalid("Cannot read operator token file"))?;
            let token = raw.trim_end_matches(['\r', '\n']);
            if !(32..=256).contains(&token.len()) || !token.bytes().all(|b| b.is_ascii_graphic()) {
                return Err(invalid("Invalid operator token"));
            }
            let mut value = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| invalid("Invalid operator token"))?;
            value.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, value);
        }
        let client = Client::builder()
            .default_headers(headers)
            .user_agent(concat!("spooltailctl/", env!("CARGO_PKG_VERSION")))
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(40))
            .build()
            .map_err(|_| invalid("Unable to initialize the HTTP client"))?;
        Ok(Self {
            base,
            client,
            authenticated: credential.is_some(),
            dry_run,
        })
    }

    pub fn url(&self, parts: &[&str]) -> Result<Url> {
        let mut url = self.base.clone();
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| invalid("Invalid broker URL"))?;
            path.pop_if_empty();
            for part in parts {
                id(part)?;
                if matches!(*part, "." | "..") {
                    return Err(invalid(
                        "Dot segments cannot be used as HTTP path identifiers",
                    ));
                }
                path.push(part);
            }
        }
        Ok(url)
    }

    pub fn get(&self, parts: &[&str]) -> Result {
        self.send(Method::GET, self.url(parts)?, None)
    }

    pub fn request(&self, path: &str) -> Result {
        // Keep requests under the configured prefix. A stream /next GET can
        // establish reader state and is deliberately excluded.
        let (path, query) = path
            .split_once('?')
            .map_or((path, None), |(p, q)| (p, Some(q)));
        let path = path
            .strip_prefix('/')
            .ok_or_else(|| invalid("Expected /path"))?;
        let parts: Vec<_> = path.split('/').collect();
        if !matches!(
            parts.first(),
            Some(&("topics" | "queues" | "partitions" | "tasks" | "stats" | "ha" | "dashboard"))
        ) || matches!(parts.last(), Some(&("next" | "events")))
            || path.contains(['%', '#', '\\'])
        {
            return Err(invalid(
                "Use a literal, read-only broker JSON path such as /stats",
            ));
        }
        let mut url = self.url(&parts)?;
        url.set_query(query);
        self.send(Method::GET, url, None)
    }

    pub fn send(&self, method: Method, url: Url, body: Option<Value>) -> Result {
        let bytes = body
            .as_ref()
            .map(|v| serde_json::to_vec(v).expect("JSON value"));
        if bytes.as_ref().is_some_and(|b| b.len() > 1024 * 1024) {
            return Err(invalid("Request exceeds the broker's 1 MiB limit"));
        }
        if self.dry_run {
            if method == Method::GET {
                return Err(invalid("--dry-run is only for writes"));
            }
            return Ok(
                json!({"dry_run":true,"method":method.as_str(),"url":url.as_str(),"body":body}),
            );
        }
        let mut request = self
            .client
            .request(method, url)
            .header("Accept", "application/json");
        if let Some(bytes) = bytes {
            request = request
                .header("Content-Type", "application/json")
                .body(bytes);
        }
        let response = request.send().map_err(|err| {
            let message = if err.is_connect() {
                "Cannot connect. Check --broker and the HTTP listener."
            } else {
                "Request failed. A write may have reached the broker. Check before retrying."
            };
            json!({"code":"transport","error":message})
        })?;
        let status = response.status();
        // History can hold up to 64 one-MiB records.
        let data = serde_json::from_reader::<_, Value>(std::io::BufReader::new(
            response.take(70 * 1024 * 1024),
        ));
        if status.is_success() {
            return data.map_err(|_| {
                json!({
                    "code":"invalid_response",
                    "error":"Expected a complete JSON response from Spooltail"
                })
            });
        }
        let mut error = data.unwrap_or(Value::Null);
        if !error["error"].is_string() || !error["code"].is_string() {
            error = json!({"code":"http_error","error":format!("HTTP {status}")});
        }
        error["http_status"] = json!(status.as_u16());
        Err(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn paths_preserve_prefix_and_escape_ids() {
        let api = Api::new("https://example.org/proxy/", true).unwrap();
        assert_eq!(
            api.url(&["topics", "x/y?#%", "records"]).unwrap().path(),
            "/proxy/topics/x%2Fy%3F%23%25/records"
        );
        assert!(api.url(&[".."]).is_err());
        assert!(Api::new("http://user:password@example.org", false).is_err());
        for path in [
            "//example.org",
            "/topics/a/streams/g/next",
            "/topics/../stats",
            "/topics/a/streams/g/%6eext",
        ] {
            assert_ne!(
                api.request(path).unwrap_err()["error"],
                "--dry-run is only for writes"
            );
        }
    }
}
