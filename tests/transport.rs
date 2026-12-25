use super::*;
use std::{
    io::{Read, Write},
    net::TcpListener,
    thread,
};

#[tokio::test]
async fn response_limit_checks_declared_and_streamed_bytes() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for (headers, body, accepted) in [
        ("Content-Length: 8\r\n", "12345678", true),
        (
            "Transfer-Encoding: chunked\r\n",
            "4\r\n1234\r\n4\r\n5678\r\n0\r\n\r\n",
            true,
        ),
        (
            "Transfer-Encoding: chunked\r\n",
            "4\r\n1234\r\n5\r\n56789\r\n0\r\n\r\n",
            false,
        ),
        ("Content-Length: 9\r\n", "123456789", false),
        (
            "Transfer-Encoding: chunked\r\n",
            "9\r\n123456789\r\n0\r\n\r\n",
            false,
        ),
        (
            "Transfer-Encoding: chunked\r\n",
            "8\r\n12345678\r\n0\r\n\r\n",
            true,
        ),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            assert!(socket.read(&mut request).await.unwrap() > 0);
            socket
                .write_all(
                    format!("HTTP/1.1 200 OK\r\n{headers}Connection: close\r\n\r\n{body}")
                        .as_bytes(),
                )
                .await
                .unwrap();
        });
        let client = Client::new(&url, "fixture".into()).unwrap();
        let response = client.shared.http.get(url).send().await.unwrap();
        let result = client.response_bytes(response, 8).await;
        if accepted {
            assert_eq!(result.unwrap().as_ref(), b"12345678");
        } else {
            assert!(matches!(
                result,
                Err(Error::ResponseTooLarge { limit_bytes: 8 })
            ));
        }
        server.await.unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn bulk_read_decodes_off_the_async_worker_and_holds_its_slot_until_done() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    thread_local! {
        static ON_ASYNC_WORKER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
    type DecodeGate = (
        tokio::sync::oneshot::Sender<()>,
        std::sync::mpsc::Receiver<()>,
    );
    static GATE: std::sync::Mutex<Option<DecodeGate>> = std::sync::Mutex::new(None);

    #[derive(Debug)]
    struct Response {
        length: usize,
        on_async_worker: bool,
    }
    impl<'de> Deserialize<'de> for Response {
        fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
            let text = String::deserialize(decoder)?;
            let on_async_worker = ON_ASYNC_WORKER.get();
            let gate = GATE.lock().unwrap().take();
            if let Some((started, release)) = gate {
                let _ = started.send(());
                if !on_async_worker {
                    let _ = release.recv();
                }
            }
            Ok(Self {
                length: text.len(),
                on_async_worker,
            })
        }
    }

    ON_ASYNC_WORKER.set(true);
    let sizes = [32, BLOCKING_READ_DECODE_BYTES];
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let boundary = Client::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        "fixture".into(),
    )
    .unwrap()
    .with_reserved_pipe("health_check");
    let server = tokio::spawn(async move {
        for size in sizes.into_iter().chain([BLOCKING_READ_DECODE_BYTES]) {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert!(socket.read(&mut [0; 1024]).await.unwrap() > 0);
            let body = format!("\"{}\"", "x".repeat(size));
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            socket.write_all(header.as_bytes()).await.unwrap();
            socket.write_all(body.as_bytes()).await.unwrap();
        }
    });

    for (size, on_async_worker) in sizes.into_iter().zip([true, false]) {
        let response: Response = boundary
            .get_json(boundary.endpoint("fixture").unwrap())
            .await
            .unwrap();
        assert_eq!(response.length, size);
        assert_eq!(response.on_async_worker, on_async_worker);
    }

    let (started, decoding) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    *GATE.lock().unwrap() = Some((started, blocked));
    {
        let mut read =
            std::pin::pin!(boundary.get_json::<Response>(boundary.endpoint("fixture").unwrap()));
        tokio::select! {
            result = &mut read => panic!("read completed before cancellation: {result:?}"),
            decoding = decoding => decoding.unwrap(),
        }
    }
    assert_eq!(boundary.shared.interactive.available_permits(), 1);
    release.send(()).unwrap();
    let _permits = tokio::time::timeout(
        Duration::from_secs(1),
        boundary.shared.interactive.acquire_many(2),
    )
    .await
    .unwrap()
    .unwrap();
    server.await.unwrap();
}

#[test]
fn quota_metadata_and_cpu_scope_are_distinguished() {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert("x-ratelimit-reset", "7".parse().unwrap());
    assert_eq!(provider_retry_delay(&headers), Some(Duration::from_secs(7)));
    headers.insert("retry-after", "3".parse().unwrap());
    assert_eq!(provider_retry_delay(&headers), Some(Duration::from_secs(3)));
    assert!(is_workspace_cpu_limit("Workspace CPU budget exceeded"));
    assert!(!is_workspace_cpu_limit("Endpoint request limit exceeded"));
    let boundary = Client::new("http://example.com", "fixture".into()).unwrap();
    boundary.open_rate_limit_gate("events", Duration::from_secs(3));
    assert_eq!(boundary.rate_limit_remaining_seconds("events"), Some(3));
    assert!(
        boundary
            .rate_limit_remaining_seconds("health_check")
            .is_none()
    );
    boundary.open_rate_limit_gate("*", Duration::from_secs(7));
    assert!(
        boundary
            .rate_limit_remaining_seconds("health_check")
            .is_some()
    );
}

#[tokio::test]
async fn interactive_body_consumption_is_bounded_and_control_has_reserved_capacity() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let boundary = Client::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        "fixture".into(),
    )
    .unwrap()
    .with_reserved_pipe("health_check");
    let release = Arc::new(tokio::sync::Notify::new());
    let (seen, mut observed) = tokio::sync::mpsc::channel(4);
    let server_release = Arc::clone(&release);
    let server = tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let seen = seen.clone();
            let release = Arc::clone(&server_release);
            tasks.spawn(async move {
                let mut request = [0; 4096];
                let size = socket.read(&mut request).await.unwrap();
                let request = String::from_utf8_lossy(&request[..size]);
                let path = request.split_whitespace().nth(1).unwrap().to_owned();
                socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
                let wait = release.notified();
                // Register before the test releases both blocked response bodies.
                tokio::pin!(wait);
                wait.as_mut().enable();
                seen.send(path.clone()).await.unwrap();
                if path.ends_with("first") || path.ends_with("second") {
                    wait.await;
                }
                socket.write_all(b"{}").await.unwrap();
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    });
    let spawn_read = |path: &str| {
        let client = boundary.clone();
        let url = client.endpoint(path).unwrap();
        tokio::spawn(async move { client.get_json::<serde_json::Value>(url).await.unwrap() })
    };
    let first = spawn_read("first");
    let second = spawn_read("second");
    observed.recv().await.unwrap();
    observed.recv().await.unwrap();
    boundary.open_rate_limit_gate("cooldown-probe", Duration::from_secs(3));
    let cooldown =
        boundary.get_json::<serde_json::Value>(boundary.endpoint("cooldown-probe").unwrap());
    tokio::select! {
        biased;
        result = cooldown => assert!(matches!(result, Err(Error::RateLimited { .. }))),
        _ = std::future::ready(()) => panic!("rate-limited read waited for a slot"),
    }
    let queued_cooldown =
        boundary.get_json::<serde_json::Value>(boundary.endpoint("queued-cooldown").unwrap());
    tokio::pin!(queued_cooldown);
    tokio::select! {
        biased;
        result = &mut queued_cooldown => panic!("read completed while saturated: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    let third = boundary.get_json::<serde_json::Value>(boundary.endpoint("third").unwrap());
    tokio::pin!(third);
    tokio::select! {
        biased;
        result = &mut third => panic!("unrelated read completed while saturated: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    boundary.open_rate_limit_gate("queued-cooldown", Duration::from_secs(3));
    tokio::select! {
        biased;
        result = &mut queued_cooldown => assert!(matches!(result, Err(Error::RateLimited { .. }))),
        _ = std::future::ready(()) => panic!("queued read did not observe the new cooldown"),
    }
    tokio::select! {
        biased;
        result = &mut third => panic!("endpoint cooldown affected an unrelated read: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    let control = spawn_read("v0/pipes/health_check.json");
    assert!(observed.recv().await.unwrap().contains("health_check"));
    control.await.unwrap();
    let queued = boundary.clone().with_deadline(Some(
        tokio::time::Instant::now() + Duration::from_millis(20),
    ));
    assert!(matches!(
        queued
            .get_json::<serde_json::Value>(queued.endpoint("deadline-probe").unwrap())
            .await,
        Err(Error::DeadlineExceeded)
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(30), observed.recv())
            .await
            .is_err()
    );
    release.notify_waiters();
    let (path, third) = tokio::join!(observed.recv(), third);
    assert_eq!(path.unwrap(), "/third");
    first.await.unwrap();
    second.await.unwrap();
    third.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn quota_headers_wake_the_endpoint_queue_before_the_body_widens_the_gate() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let boundary = Client::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        "fixture".into(),
    )
    .unwrap()
    .with_reserved_pipe("health_check");
    let _busy = boundary.shared.interactive.acquire().await.unwrap();
    let _control = boundary.shared.control.acquire().await.unwrap();
    let (accepted, request_seen) = tokio::sync::oneshot::channel();
    let (headers, send_headers) = tokio::sync::oneshot::channel();
    let (body, send_body) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        assert!(socket.read(&mut [0; 4096]).await.unwrap() > 0);
        accepted.send(()).unwrap();
        let message = b"{\"error\":\"workspace CPU budget exceeded\"}";
        send_headers.await.unwrap();
        socket.write_all(format!(
            "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 9\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            message.len(),
        ).as_bytes()).await.unwrap();
        send_body.await.unwrap();
        socket.write_all(message).await.unwrap();
    });
    let endpoint = boundary.endpoint("v0/pipes/events.json").unwrap();
    let limited = tokio::spawn({
        let boundary = boundary.clone();
        let endpoint = endpoint.clone();
        async move { boundary.get_json::<serde_json::Value>(endpoint).await }
    });
    request_seen.await.unwrap();
    let waiting_events = boundary.get_json::<serde_json::Value>(endpoint);
    let waiting_control = boundary
        .get_json::<serde_json::Value>(boundary.endpoint("v0/pipes/health_check.json").unwrap());
    tokio::pin!(waiting_events, waiting_control);
    tokio::select! {
        biased;
        result = &mut waiting_events => panic!("events read bypassed admission: {result:?}"),
        result = &mut waiting_control => panic!("control read bypassed admission: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    headers.send(()).unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), waiting_events)
            .await
            .unwrap(),
        Err(Error::RateLimited { .. })
    ));
    tokio::select! {
        biased;
        result = &mut waiting_control => panic!("endpoint limit affected control: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    body.send(()).unwrap();
    assert!(matches!(
        limited.await.unwrap(),
        Err(Error::RateLimited {
            retry_after_seconds: 9
        })
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), waiting_control)
            .await
            .unwrap(),
        Err(Error::RateLimited { .. })
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn ambiguous_append_body_timeout_is_not_replayed() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let boundary = Client::new_with_request_timeout(
        &format!("http://{}", listener.local_addr().unwrap()),
        "fixture".into(),
        Duration::from_millis(50),
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = [0; 4096];
        assert!(socket.read(&mut request).await.unwrap() > 0);
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(150), listener.accept())
                .await
                .is_err()
        );
    });
    assert!(matches!(
        boundary
            .post_ndjson(
                boundary.endpoint("events").unwrap(),
                &[serde_json::json!({"id": 1})]
            )
            .await,
        Err(Error::DeadlineExceeded) | Err(Error::Request(_))
    ));
    // The request deadline can expire before the fixture accepts a connection.
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .expect("append fixture did not finish its partial-response check")
        .unwrap();
}

#[tokio::test]
async fn retries_release_capacity_and_recheck_cooldowns_before_sending() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let boundary = Client::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        "fixture".into(),
    )
    .unwrap()
    .with_reserved_pipe("health_check");
    let (seen, mut observed) = tokio::sync::mpsc::channel(3);
    let server = tokio::spawn(async move {
        for _ in 0..3 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let count = socket.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..count]);
            let path = request.split_whitespace().nth(1).unwrap().to_owned();
            let response = if path == "/healthy" {
                &b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"[..]
            } else {
                &b"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"[..]
            };
            socket.write_all(response).await.unwrap();
            seen.send(path).await.unwrap();
        }
        // Both retrying operations must observe the cooldown instead of sending again.
        assert!(
            tokio::time::timeout(Duration::from_millis(1200), listener.accept())
                .await
                .is_err()
        );
    });
    let spawn_read = |path: &str| {
        let client = boundary.clone();
        let url = client.endpoint(path).unwrap();
        tokio::spawn(async move { client.get_json::<serde_json::Value>(url).await })
    };
    let first = spawn_read("first");
    let second = spawn_read("second");
    observed.recv().await.unwrap();
    observed.recv().await.unwrap();
    tokio::time::timeout(Duration::from_millis(300), async {
        while boundary.shared.interactive.available_permits() != 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("retry delays must release interactive permits");
    let healthy = spawn_read("healthy");
    assert_eq!(
        tokio::time::timeout(Duration::from_millis(300), observed.recv())
            .await
            .unwrap()
            .unwrap(),
        "/healthy"
    );
    healthy.await.unwrap().unwrap();
    boundary.open_rate_limit_gate("*", Duration::from_secs(3));
    assert!(matches!(
        first.await.unwrap(),
        Err(Error::RateLimited { .. })
    ));
    assert!(matches!(
        second.await.unwrap(),
        Err(Error::RateLimited { .. })
    ));
    server.await.unwrap();
}
#[test]
fn transport_errors_are_bounded_before_logging() {
    let prefix = "品".repeat(512);
    assert_eq!(truncate_error(&prefix), prefix);
    assert_eq!(
        truncate_error(&format!("{prefix}目")),
        format!("{prefix}...")
    );
}

#[test]
fn only_unprocessed_events_responses_are_safe_to_retry() {
    assert!(is_retryable(StatusCode::TOO_MANY_REQUESTS));
    assert!(!is_retryable(StatusCode::INTERNAL_SERVER_ERROR));
    assert!(is_retryable(StatusCode::SERVICE_UNAVAILABLE));
}

#[test]
fn rate_limit_gate_is_shared_without_exposing_query_parameters() {
    let boundary =
        Client::new("https://example.com", "test-token".to_owned()).expect("valid boundary");
    let clone = boundary.clone();
    boundary.open_rate_limit_gate("page_views", std::time::Duration::from_secs(1));

    assert!(clone.rate_limit_remaining_seconds("page_views").is_some());
    assert!(clone.rate_limit_remaining_seconds("health_check").is_none());
    assert_eq!(
        endpoint_label(
            &Url::parse("https://example.com/v0/pipes/page_views.json?token=secret")
                .expect("valid URL")
        ),
        "page_views"
    );
}

#[tokio::test]
async fn bulk_append_gzip_preserves_exact_rows_and_acknowledgements() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let rows = vec![serde_json::json!({
        "duration_ms": "101.250000000000001",
        "message": "example!".repeat(10_000),
    })];
    let expected = rows.clone();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = std::io::BufReader::new(&mut stream);
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            std::io::BufRead::read_line(&mut reader, &mut line).unwrap();
            headers.push_str(&line);
            if line == "\r\n" {
                break;
            }
        }
        let lower = headers.to_lowercase();
        assert!(lower.contains("wait=true"));
        assert!(lower.contains("content-encoding: gzip"));
        let length = lower
            .lines()
            .find_map(|line| {
                line.strip_prefix("content-length: ")?
                    .trim()
                    .parse::<usize>()
                    .ok()
            })
            .unwrap();
        assert!(length < 2_000);
        let mut compressed = vec![0; length];
        reader.read_exact(&mut compressed).unwrap();
        let mut body = String::new();
        flate2::read::GzDecoder::new(compressed.as_slice())
            .read_to_string(&mut body)
            .unwrap();
        assert!(body.ends_with('\n'));
        let actual = body
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        let response = r#"{"successful_rows":1,"quarantined_rows":0}"#;
        write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
    });
    let boundary = Client::new(&format!("http://{address}"), "fixture".to_owned()).unwrap();
    let receipt = boundary.append("fixture", &rows).await.unwrap();
    assert!(boundary.stats().upload_bytes < 2_000);
    assert_eq!(receipt.successful_rows, 1);
    assert_eq!(receipt.quarantined_rows, 0);
    server.join().unwrap();
}
