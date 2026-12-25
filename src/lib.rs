#![doc = include_str!("../README.md")]

use chrono::{DateTime, Utc};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::time::sleep;
use url::Url;

mod append;
mod read;

pub use append::AppendReceipt;
pub use read::QueryResponse;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const RETRY_DELAYS: [Duration; 2] = [Duration::from_millis(100), Duration::from_millis(300)];
const RATE_LIMIT_BACKOFF: Duration = Duration::from_secs(1);
const BLOCKING_READ_DECODE_BYTES: usize = 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
const MAX_ERROR_BYTES: usize = 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Tinybird response exceeds its {limit_bytes}-byte bound")]
    ResponseTooLarge { limit_bytes: usize },
    #[error("Tinybird deadline exceeded; reconcile any pending write before retrying")]
    DeadlineExceeded,
    #[error("Tinybird configuration is invalid: {0}")]
    InvalidConfig(&'static str),
    #[error("Tinybird request failed")]
    Request(#[source] reqwest::Error),
    #[error("Tinybird returned HTTP {status}: {message}")]
    Http { status: StatusCode, message: String },
    #[error(
        "Tinybird append returned HTTP {status}, retry after {retry_after_seconds} seconds: {message}"
    )]
    AppendDeferred {
        status: StatusCode,
        message: String,
        retry_after_seconds: u64,
    },
    #[error("Tinybird append quarantined rows: {response}")]
    AppendQuarantined { response: serde_json::Value },
    #[error("Tinybird request is locally rate-limited for another {retry_after_seconds} seconds")]
    RateLimited { retry_after_seconds: u64 },
    #[error("Tinybird response could not be decoded")]
    Decode(#[source] serde_json::Error),
    #[error("Tinybird response decode task failed")]
    DecodeTask(#[source] tokio::task::JoinError),
    #[error("Tinybird append payload could not be compressed")]
    Compression(#[source] std::io::Error),
    #[error(
        "Tinybird accepted {successful_rows} rows and quarantined {quarantined_rows}; expected {expected_rows} accepted rows"
    )]
    IngestionMismatch {
        expected_rows: usize,
        successful_rows: usize,
        quarantined_rows: usize,
    },
}

impl Error {
    /// Remaining read cooldown, including the first provider quota rejection.
    pub fn retry_after_seconds(&self) -> Option<u64> {
        match self {
            Self::AppendDeferred {
                retry_after_seconds,
                ..
            } => Some(*retry_after_seconds),
            Self::RateLimited {
                retry_after_seconds,
            } => Some((*retry_after_seconds).max(1)),
            Self::Http { status, .. } if *status == StatusCode::TOO_MANY_REQUESTS => {
                Some(RATE_LIMIT_BACKOFF.as_secs())
            }
            _ => None,
        }
    }
}

/// Reusable client for a single Tinybird origin and credential.
#[derive(Clone)]
pub struct Client {
    client: reqwest::Client,
    base_url: Arc<Url>,
    token: Arc<str>,
    reserved_pipe: Option<Arc<str>>,
    pressure: Arc<ReadPressure>,
    request_timeout: Duration,
    finish_until: Option<tokio::time::Instant>,
}

struct ReadPressure {
    interactive: Arc<tokio::sync::Semaphore>,
    control: Arc<tokio::sync::Semaphore>,
    cooldowns: Mutex<std::collections::HashMap<String, Instant>>,
    cooldown_changed: tokio::sync::Notify,
}

fn encode_form(params: &[(&str, &str)]) -> bytes::Bytes {
    url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(params.iter().copied())
        .finish()
        .into()
}

impl Client {
    /// Connect to a regional API origin with a 20-second operation timeout.
    pub fn new(base_url: &str, token: String) -> Result<Self, Error> {
        Self::new_with_request_timeout(base_url, token, REQUEST_TIMEOUT)
    }

    /// Choose a total timeout including read admission, retries and response bodies.
    pub fn new_with_request_timeout(
        base_url: &str,
        token: String,
        request_timeout: Duration,
    ) -> Result<Self, Error> {
        if token.trim().is_empty() {
            return Err(Error::InvalidConfig("token cannot be empty"));
        }
        if request_timeout.is_zero() {
            return Err(Error::InvalidConfig("request timeout cannot be zero"));
        }
        let mut base_url =
            Url::parse(base_url).map_err(|_| Error::InvalidConfig("API URL must be absolute"))?;
        if base_url.scheme() != "https" && base_url.scheme() != "http" {
            return Err(Error::InvalidConfig("API URL must use HTTP or HTTPS"));
        }
        if base_url.host_str().is_none() {
            return Err(Error::InvalidConfig("API URL must have a host"));
        }
        if !base_url.username().is_empty()
            || base_url.password().is_some()
            || base_url.query().is_some()
            || base_url.fragment().is_some()
        {
            return Err(Error::InvalidConfig(
                "API URL must omit credentials, query and fragment",
            ));
        }
        if !base_url.path().ends_with('/') {
            base_url.set_path(&format!("{}/", base_url.path()));
        }
        #[expect(deprecated, reason = "Use ring when the process has no TLS provider")]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(request_timeout)
            .http2_adaptive_window(true)
            .build()
            .map_err(Error::Request)?;
        Ok(Self {
            client,
            base_url: Arc::new(base_url),
            token: token.into(),
            reserved_pipe: None,
            pressure: Arc::new(ReadPressure {
                interactive: Arc::new(tokio::sync::Semaphore::new(2)),
                control: Arc::new(tokio::sync::Semaphore::new(1)),
                cooldowns: Mutex::new(std::collections::HashMap::new()),
                cooldown_changed: tokio::sync::Notify::new(),
            }),
            request_timeout,
            finish_until: None,
        })
    }

    /// Reserve one independent read slot for a small control pipe.
    pub fn with_reserved_pipe(mut self, name: &str) -> Self {
        self.reserved_pipe = Some(name.into());
        self
    }

    /// Configured operation timeout.
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    /// Sleep within the same absolute deadline as subsequent requests.
    pub async fn wait_for_retry(&self, delay: Duration) -> Result<(), Error> {
        self.before_deadline(async {
            sleep(delay).await;
            Ok(())
        })
        .await
    }

    fn check_origin(&self, url: &Url) -> Result<(), Error> {
        if url.origin() != self.base_url.origin()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(Error::InvalidConfig("expected the configured API origin"));
        }
        Ok(())
    }

    /// Resolve a relative API path for a lower-level request.
    pub fn endpoint(&self, path: &str) -> Result<Url, Error> {
        self.base_url
            .join(path)
            .map_err(|_| Error::InvalidConfig("API URL cannot resolve endpoint path"))
    }

    /// A mutation may have committed even when its response is lost. Never retry it here.
    pub async fn post_form_json_once<T: DeserializeOwned>(
        &self,
        url: Url,
        parameters: &[(&str, &str)],
    ) -> Result<T, Error> {
        self.check_origin(&url)?;
        self.before_deadline(async {
            let body = encode_form(parameters);
            let response = self
                .client
                .post(url)
                .bearer_auth(&self.token)
                .header(
                    reqwest::header::CONTENT_TYPE,
                    "application/x-www-form-urlencoded",
                )
                .body(body)
                .send()
                .await
                .map_err(Error::Request)?;
            let status = response.status();
            let bytes = response_bytes(response, MAX_ERROR_BYTES).await?;
            if !status.is_success() {
                return Err(Error::Http {
                    status,
                    message: String::from_utf8_lossy(&bytes).into_owned(),
                });
            }
            serde_json::from_slice(&bytes).map_err(Error::Decode)
        })
        .await
    }

    // Only HTTP and retry futures belong here: never cancel filesystem writes
    // or detached work by wrapping them in this deadline.
    async fn before_deadline<T>(
        &self,
        operation: impl std::future::Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        let Some(until) = self.finish_until else {
            return operation.await;
        };
        self.check_deadline()?;
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(until) => Err(Error::DeadlineExceeded),
            result = operation => {
                if tokio::time::Instant::now() >= until {
                    Err(Error::DeadlineExceeded)
                } else {
                    result
                }
            }
        }
    }

    /// Set or shorten an absolute deadline shared by all operations on this clone.
    pub fn with_deadline(mut self, until: Option<tokio::time::Instant>) -> Self {
        self.finish_until = self.finish_until.into_iter().chain(until).min();
        self
    }

    fn bounded(&self) -> Self {
        self.clone()
            .with_deadline(Some(tokio::time::Instant::now() + self.request_timeout))
    }

    fn check_deadline(&self) -> Result<(), Error> {
        if self
            .finish_until
            .is_some_and(|until| tokio::time::Instant::now() >= until)
        {
            Err(Error::DeadlineExceeded)
        } else {
            Ok(())
        }
    }
}

// Tinybird's reset header is a relative number of seconds, not a Unix timestamp.
fn provider_retry_delay(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    Some(Duration::from_secs(
        provider_retry_seconds(headers)?.clamp(1, 3_600),
    ))
}

fn provider_retry_seconds(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let retry_after = headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok());
    let seconds = retry_after
        .and_then(|value| value.parse::<u64>().ok())
        .or_else(|| {
            retry_after
                .and_then(|value| DateTime::parse_from_rfc2822(value).ok())
                .map(|date| (date.with_timezone(&Utc) - Utc::now()).num_seconds().max(1) as u64)
        })
        .or_else(|| {
            headers
                .get("x-ratelimit-reset")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
        })?;
    Some(seconds.max(1))
}

fn is_workspace_cpu_limit(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    message.contains("cpu") && (message.contains("workspace") || message.contains("budget"))
}

async fn response_bytes(
    mut response: reqwest::Response,
    limit_bytes: usize,
) -> Result<bytes::Bytes, Error> {
    if response
        .content_length()
        .is_some_and(|length| length > limit_bytes as u64)
    {
        return Err(Error::ResponseTooLarge { limit_bytes });
    }
    // Keep a single HTTP chunk as-is. Allocate only when fragments need joining.
    let Some(first) = response.chunk().await.map_err(Error::Request)? else {
        return Ok(bytes::Bytes::new());
    };
    if first.len() > limit_bytes {
        return Err(Error::ResponseTooLarge { limit_bytes });
    }
    let Some(mut chunk) = response.chunk().await.map_err(Error::Request)? else {
        return Ok(first);
    };
    let mut body = bytes::BytesMut::from(first);
    loop {
        if chunk.len() > limit_bytes - body.len() {
            return Err(Error::ResponseTooLarge { limit_bytes });
        }
        body.extend_from_slice(&chunk);
        let Some(next) = response.chunk().await.map_err(Error::Request)? else {
            return Ok(body.freeze());
        };
        chunk = next;
    }
}

async fn http_error(response: reqwest::Response, preserve_reason: bool) -> Error {
    let status = response.status();
    let message = match response_bytes(response, MAX_ERROR_BYTES).await {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(error) => format!("response body unavailable: {error}"),
    };
    Error::Http {
        status,
        message: if preserve_reason {
            message
        } else {
            truncate_error(&message)
        },
    }
}

fn truncate_error(message: &str) -> String {
    const LIMIT: usize = 512;
    let Some((end, _)) = message.char_indices().nth(LIMIT) else {
        return message.to_owned();
    };
    let mut value = String::with_capacity(end + 3);
    value.push_str(&message[..end]);
    value.push_str("...");
    value
}

fn endpoint_label(url: &Url) -> &str {
    url.path_segments()
        .and_then(Iterator::last)
        .unwrap_or("unknown")
        .trim_end_matches(".json")
}

const fn is_retryable(status: StatusCode) -> bool {
    matches!(status.as_u16(), 429 | 503)
}

#[cfg(test)]
#[path = "../tests/deadlines.rs"]
mod deadline_tests;
#[cfg(test)]
#[path = "../tests/transport.rs"]
mod transport_tests;
