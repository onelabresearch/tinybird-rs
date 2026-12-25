use super::*;

/// Acknowledgement returned after Tinybird processed a batch.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct AppendReceipt {
    pub successful_rows: usize,
    pub quarantined_rows: usize,
}

enum AppendMode {
    Once,
    Retry,
    Reconcile,
}

// Enforce the uncompressed limit while serializing, including a final newline.
struct Batch {
    bytes: Vec<u8>,
    limit: usize,
}

impl std::io::Write for Batch {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.len() >= self.limit - self.bytes.len() {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Client {
    /// Send a single NDJSON batch and check the exact accepted row count.
    pub async fn append<T: Serialize>(
        &self,
        datasource: &str,
        rows: &[T],
    ) -> Result<AppendReceipt, Error> {
        if datasource.trim().is_empty() {
            return Err(Error::InvalidConfig("empty data source name"));
        }
        let mut url = self.endpoint("v0/events")?;
        url.query_pairs_mut().append_pair("name", datasource);
        self.post_ndjson_once(url, rows).await
    }

    /// Append with retries on HTTP 429 and 503 only.
    pub async fn post_ndjson<T>(&self, url: Url, rows: &[T]) -> Result<AppendReceipt, Error>
    where
        T: Serialize,
    {
        self.send_rows(url, rows, AppendMode::Retry).await
    }

    /// Append without application retries, including to a staging URL.
    pub async fn post_ndjson_once<T: Serialize>(
        &self,
        url: Url,
        rows: &[T],
    ) -> Result<AppendReceipt, Error> {
        self.send_rows(url, rows, AppendMode::Once).await
    }

    async fn send_rows<T: Serialize>(
        &self,
        url: Url,
        rows: &[T],
        mode: AppendMode,
    ) -> Result<AppendReceipt, Error> {
        self.check_origin(&url)?;
        let bounded = self.bounded();
        bounded
            .before_deadline(Box::pin(async {
                let limit = self.shared.options.max_upload_bytes;
                let mut payload = Batch {
                    bytes: Vec::new(),
                    limit,
                };
                for (index, row) in rows.iter().enumerate() {
                    if index % 64 == 0 {
                        tokio::task::yield_now().await;
                        bounded.check_deadline()?;
                    }
                    serde_json::to_writer(&mut payload, row).map_err(|e| {
                        if e.io_error_kind() == Some(std::io::ErrorKind::FileTooLarge) {
                            Error::UploadTooLarge { limit_bytes: limit }
                        } else {
                            Error::Encode(e)
                        }
                    })?;
                    payload.bytes.push(b'\n');
                }
                bounded
                    .post_encoded_inner(url, payload.bytes.into(), rows.len(), mode)
                    .await
            }))
            .await
    }

    /// Send pre-encoded NDJSON once, retaining rejection details for reconciliation.
    pub async fn post_encoded(
        &self,
        url: Url,
        payload: bytes::Bytes,
        row_count: usize,
    ) -> Result<AppendReceipt, Error> {
        self.check_origin(&url)?;
        let bounded = self.bounded();
        bounded
            .before_deadline(Box::pin(bounded.post_encoded_inner(
                url,
                payload,
                row_count,
                AppendMode::Reconcile,
            )))
            .await
    }

    async fn post_encoded_inner(
        &self,
        mut url: Url,
        mut payload: bytes::Bytes,
        row_count: usize,
        mode: AppendMode,
    ) -> Result<AppendReceipt, Error> {
        let limit_bytes = self.shared.options.max_upload_bytes;
        if payload.len() > limit_bytes {
            return Err(Error::UploadTooLarge { limit_bytes });
        }
        url.query_pairs_mut().append_pair("wait", "true");
        let compressed = payload.len() >= 64 * 1024;
        if compressed {
            payload = tokio::task::spawn_blocking(move || {
                use std::io::Write;
                let mut encoder =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
                encoder.write_all(&payload)?;
                encoder.finish()
            })
            .await
            .map_err(|error| Error::Compression(std::io::Error::other(error)))?
            .map_err(Error::Compression)?
            .into();
        }
        let preserve = matches!(mode, AppendMode::Reconcile);
        for (attempt, retry_delay) in self.attempts(matches!(mode, AppendMode::Retry)) {
            self.check_deadline()?;
            let request = self
                .shared
                .http
                .post(url.clone())
                .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
                .body(payload.clone());
            let request = if compressed {
                request.header(reqwest::header::CONTENT_ENCODING, "gzip")
            } else {
                request
            };
            let response = self.send(request, payload.len(), attempt).await;
            match response {
                Ok(response) if response.status().is_success() => {
                    if response.status() != reqwest::StatusCode::OK {
                        return Err(Error::InvalidConfig(
                            "append requires HTTP 200 acknowledgement with wait=true",
                        ));
                    }
                    let bytes = self.response_bytes(response, MAX_ERROR_BYTES).await?;
                    let receipt: AppendReceipt =
                        serde_json::from_slice(&bytes).map_err(Error::Decode)?;
                    if preserve && receipt.quarantined_rows != 0 {
                        return Err(Error::AppendQuarantined {
                            response: serde_json::from_slice(&bytes).map_err(Error::Decode)?,
                        });
                    }
                    if receipt.successful_rows != row_count || receipt.quarantined_rows != 0 {
                        return Err(Error::IngestionMismatch {
                            expected_rows: row_count,
                            successful_rows: receipt.successful_rows,
                            quarantined_rows: receipt.quarantined_rows,
                        });
                    }
                    return Ok(receipt);
                }
                Ok(response) if is_retryable(response.status()) && retry_delay.is_some() => {
                    let delay = provider_retry_delay(response.headers())
                        .unwrap_or(retry_delay.expect("guard requires a retry delay"));
                    drop(response);
                    sleep(delay).await;
                }
                Ok(response) => {
                    let status = response.status();
                    let retry_after_seconds = provider_retry_seconds(response.headers())
                        .unwrap_or(RATE_LIMIT_BACKOFF.as_secs());
                    let error = self.http_error(response, preserve).await;
                    if preserve && is_retryable(status) {
                        let Error::Http { message, .. } = error else {
                            unreachable!()
                        };
                        return Err(Error::AppendDeferred {
                            status,
                            message,
                            retry_after_seconds,
                        });
                    }
                    return Err(error);
                }
                Err(error) => return Err(Error::Request(error)),
            }
        }
        Err(Error::InvalidConfig("retry loop exhausted unexpectedly"))
    }
}
