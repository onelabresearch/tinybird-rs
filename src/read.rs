use super::*;

/// A single JSON result page. The caller owns pagination.
#[derive(Debug, Deserialize)]
pub struct QueryResponse<T> {
    pub data: Vec<T>,
    pub rows: usize,
}

impl Client {
    /// Read one JSON pipe page using form parameters.
    pub async fn query<T: DeserializeOwned + Send + 'static>(
        &self,
        pipe: &str,
        params: &[(&str, &str)],
    ) -> Result<QueryResponse<T>, Error> {
        if pipe.is_empty()
            || !pipe
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return Err(Error::InvalidConfig("invalid pipe name"));
        }
        let url = self.endpoint(&format!("v0/pipes/{pipe}.json"))?;
        self.post_form_json(url, params).await
    }

    /// Read JSON with bounded retries.
    pub async fn get_json<T>(&self, url: Url) -> Result<T, Error>
    where
        T: DeserializeOwned + Send + 'static,
    {
        self.read_json(url, None).await
    }

    /// Submit a read-only form with bounded retries.
    pub async fn post_form_json<T>(&self, url: Url, parameters: &[(&str, &str)]) -> Result<T, Error>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let body = encode_form(parameters);
        self.read_json(url, Some(body)).await
    }

    async fn read_json<T>(&self, url: Url, form: Option<bytes::Bytes>) -> Result<T, Error>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let bounded = self.bounded();
        bounded
            .before_deadline(Box::pin(bounded.read_json_inner(url, form)))
            .await
    }

    async fn read_json_inner<T>(&self, url: Url, form: Option<bytes::Bytes>) -> Result<T, Error>
    where
        T: DeserializeOwned + Send + 'static,
    {
        self.check_origin(&url)?;
        let endpoint = endpoint_label(&url);
        let started = Instant::now();
        let lane = if self.reserved_pipe.as_deref() == Some(endpoint) {
            &self.pressure.control
        } else {
            &self.pressure.interactive
        };
        let observe = |outcome: &str, attempts: usize| {
            tracing::warn!(
                operation = "read",
                endpoint,
                outcome,
                attempts,
                elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                "Tinybird request"
            );
        };
        let check_cooldown = |attempt| {
            if let Some(retry_after_seconds) = self.rate_limit_remaining_seconds(endpoint) {
                observe("rate_limited", attempt);
                return Err(Error::RateLimited {
                    retry_after_seconds,
                });
            }
            Ok(())
        };
        for (attempt, retry_delay) in RETRY_DELAYS.into_iter().map(Some).chain([None]).enumerate() {
            self.check_deadline()?;
            let permit = if let Ok(permit) = Arc::clone(lane).try_acquire_owned() {
                permit
            } else {
                let admission = Arc::clone(lane).acquire_owned();
                tokio::pin!(admission);
                loop {
                    // Subscribe before checking the gate, and keep the same FIFO
                    // position if a notification was for a different endpoint.
                    let changed = self.pressure.cooldown_changed.notified();
                    check_cooldown(attempt)?;
                    tokio::select! {
                        permit = &mut admission => {
                            break permit.map_err(|_| Error::InvalidConfig("read admission closed"))?;
                        }
                        () = changed => {}
                    }
                }
            };
            check_cooldown(attempt)?;
            let request = match &form {
                Some(body) => self
                    .client
                    .post(url.clone())
                    .header(
                        reqwest::header::CONTENT_TYPE,
                        "application/x-www-form-urlencoded",
                    )
                    .body(body.clone()),
                None => self.client.get(url.clone()),
            };
            let response = request.bearer_auth(&self.token).send().await;
            match response {
                Ok(response) if response.status().is_success() => {
                    let bytes = match response_bytes(response, MAX_RESPONSE_BYTES).await {
                        Ok(bytes) => bytes,
                        Err(error) => {
                            observe("response_error", attempt + 1);
                            return Err(error);
                        }
                    };
                    let decoded_bytes = bytes.len();
                    // Keep the read slot until decoding finishes, even if the caller times out.
                    let (decoded, permit) = if bytes.len() >= BLOCKING_READ_DECODE_BYTES {
                        tokio::task::spawn_blocking(move || {
                            (serde_json::from_slice(&bytes), permit)
                        })
                        .await
                        .map_err(Error::DecodeTask)?
                    } else {
                        (serde_json::from_slice(&bytes), permit)
                    };
                    match decoded {
                        Ok(value) => {
                            tracing::debug!(
                                operation = "read",
                                endpoint,
                                outcome = "ok",
                                attempts = attempt + 1,
                                decoded_bytes,
                                elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                                "Tinybird request"
                            );
                            return Ok(value);
                        }
                        Err(error) if error.is_eof() && retry_delay.is_some() => {
                            observe("truncated_response", attempt + 1);
                            drop(permit);
                            sleep(retry_delay.expect("guard requires a retry delay")).await;
                        }
                        Err(error) => {
                            observe("decode_error", attempt + 1);
                            return Err(Error::Decode(error));
                        }
                    }
                }
                Ok(response)
                    if matches!(response.status().as_u16(), 500 | 503) && retry_delay.is_some() =>
                {
                    let delay = provider_retry_delay(response.headers())
                        .unwrap_or(retry_delay.expect("guard requires a retry delay"));
                    drop(response);
                    drop(permit);
                    sleep(delay).await;
                }
                Ok(response) => {
                    let status = response.status();
                    observe(status.as_str(), attempt + 1);
                    if status == StatusCode::TOO_MANY_REQUESTS {
                        let delay =
                            provider_retry_delay(response.headers()).unwrap_or(RATE_LIMIT_BACKOFF);
                        // Apply the endpoint limit as soon as the provider sends
                        // the status. Only the response body can widen its scope.
                        self.open_rate_limit_gate(endpoint, delay);
                        let error = http_error(response, false).await;
                        let workspace_cpu = matches!(&error, Error::Http { message, .. }
                            if is_workspace_cpu_limit(message));
                        self.open_rate_limit_gate(
                            if workspace_cpu { "*" } else { endpoint },
                            delay,
                        );
                        return Err(Error::RateLimited {
                            retry_after_seconds: delay.as_secs().max(1),
                        });
                    }
                    return Err(http_error(response, false).await);
                }
                Err(error)
                    if (error.is_connect() || error.is_timeout()) && retry_delay.is_some() =>
                {
                    drop(permit);
                    sleep(retry_delay.expect("guard requires a retry delay")).await;
                }
                Err(error) => {
                    observe("request_error", attempt + 1);
                    return Err(Error::Request(error));
                }
            }
        }
        Err(Error::InvalidConfig("retry loop exhausted unexpectedly"))
    }

    pub(super) fn rate_limit_remaining_seconds(&self, endpoint: &str) -> Option<u64> {
        let now = Instant::now();
        let mut gates = self
            .pressure
            .cooldowns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        gates.retain(|_, until| *until > now);
        [gates.get(endpoint), gates.get("*")]
            .into_iter()
            .flatten()
            .max()
            .map(|until| {
                let remaining = until.duration_since(now);
                remaining.as_secs() + u64::from(remaining.subsec_nanos() != 0)
            })
    }

    pub(super) fn open_rate_limit_gate(&self, endpoint: &str, delay: Duration) {
        let until = Instant::now() + delay;
        let mut gates = self
            .pressure
            .cooldowns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        gates.retain(|_, until| *until > Instant::now());
        gates
            .entry(endpoint.to_owned())
            .and_modify(|current| *current = (*current).max(until))
            .or_insert(until);
        drop(gates);
        self.pressure.cooldown_changed.notify_waiters();
    }
}
