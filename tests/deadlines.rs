use super::*;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn administrative_mutation_does_not_retry_an_uncertain_server_failure() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        "fixture".into(),
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_request(&mut stream).await;
        assert!(String::from_utf8_lossy(&request).starts_with("POST /delete"));
        stream.write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}").await.unwrap();
        drop(stream);
        tokio::time::timeout(Duration::from_millis(300), listener.accept())
            .await
            .is_err()
    });
    let result = client
        .post_form_json_once::<Value>(
            client.endpoint("delete").unwrap(),
            &[("delete_condition", "id='example'")],
        )
        .await;
    assert!(matches!(result,Err(Error::Http{status,..}) if status.as_u16()==500));
    assert!(server.await.unwrap());
}

#[tokio::test]
async fn deadline_expiring_during_payload_preparation_prevents_the_first_request() {
    struct SlowRow;
    impl Serialize for SlowRow {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            // Deliberately non-yielding fixture: no HTTP may start afterwards.
            std::thread::sleep(Duration::from_millis(40));
            serializer.serialize_u64(1)
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let client = Client::new(&url, "fixture".into())
        .unwrap()
        .with_deadline(Some(
            tokio::time::Instant::now() + Duration::from_millis(10),
        ));
    assert!(matches!(
        client
            .post_ndjson(client.endpoint("events").unwrap(), &[SlowRow])
            .await,
        Err(Error::DeadlineExceeded)
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn expired_clients_never_send_or_extend_their_original_allowance() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let expired = Some(tokio::time::Instant::now());
    let later = Some(tokio::time::Instant::now() + Duration::from_secs(60));
    let read = Client::new(&url, "fixture".into())
        .unwrap()
        .with_deadline(expired);
    let read = read.clone().with_deadline(later).with_deadline(None);
    let append = Client::new(&url, "fixture".into())
        .unwrap()
        .with_deadline(expired);
    let append = append.clone().with_deadline(later).with_deadline(None);
    let query = read.get_json::<Value>(read.endpoint("read").unwrap()).await;
    let write = append
        .post_ndjson(append.endpoint("events").unwrap(), &[json!({"id":1})])
        .await;
    assert!(matches!(query, Err(Error::DeadlineExceeded)));
    assert!(matches!(write, Err(Error::DeadlineExceeded)));
    assert!(matches!(
        read.wait_for_retry(Duration::ZERO).await,
        Err(Error::DeadlineExceeded)
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
}

async fn read_request(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
    let mut bytes = Vec::new();
    let header_end = loop {
        let mut chunk = [0; 4096];
        let count = stream.read(&mut chunk).await.unwrap();
        assert!(count > 0 && bytes.len() < 64 * 1024);
        bytes.extend_from_slice(&chunk[..count]);
        if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            break end + 4;
        }
    };
    let headers = String::from_utf8_lossy(&bytes[..header_end]);
    let length: usize = headers
        .lines()
        .find_map(|line| {
            line.to_ascii_lowercase()
                .strip_prefix("content-length:")
                .map(|value| value.trim().parse().unwrap())
        })
        .unwrap_or(0);
    while bytes.len() < header_end + length {
        let mut chunk = [0; 4096];
        let count = stream.read(&mut chunk).await.unwrap();
        assert!(count > 0);
        bytes.extend_from_slice(&chunk[..count]);
    }
    bytes
}

#[tokio::test]
async fn deadline_bounds_read_and_append_headers_bodies_and_retry_waits() {
    for append in [false, true] {
        for stage in ["headers", "body", "retry"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let (release, released) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = read_request(&mut stream).await;
                match stage {
                    "body" => stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1024\r\n\r\n{").await.unwrap(),
                    "retry" => stream.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap(),
                    _ => {}
                }
                released.await.unwrap();
                drop(stream);
                assert!(
                    tokio::time::timeout(Duration::from_millis(150), listener.accept())
                        .await
                        .is_err(),
                    "unexpected second request at {stage}"
                );
                request
            });
            let client = Client::new(&url, "fixture".into())
                .unwrap()
                .with_deadline(Some(
                    tokio::time::Instant::now() + Duration::from_millis(50),
                ));
            let started = Instant::now();
            let result = if append {
                client
                    .post_ndjson(client.endpoint("events").unwrap(), &[json!({"id":1})])
                    .await
                    .map(|_| ())
            } else {
                client
                    .get_json::<Value>(client.endpoint("read").unwrap())
                    .await
                    .map(|_| ())
            };
            assert!(
                matches!(result, Err(Error::DeadlineExceeded)),
                "append={append} stage={stage}: {result:?}"
            );
            assert!(started.elapsed() < Duration::from_secs(2));
            release.send(()).unwrap();
            let request = tokio::time::timeout(Duration::from_secs(3), server)
                .await
                .unwrap()
                .unwrap();
            if append {
                assert!(String::from_utf8_lossy(&request).contains("wait=true"));
            }
        }
    }
}

#[tokio::test]
async fn consistency_retry_sleep_is_bounded_by_the_same_deadline() {
    let read = Client::new("http://127.0.0.1:1", "fixture".into())
        .unwrap()
        .with_deadline(Some(
            tokio::time::Instant::now() + Duration::from_millis(30),
        ));
    let started = Instant::now();
    assert!(matches!(
        read.wait_for_retry(Duration::from_secs(30)).await,
        Err(Error::DeadlineExceeded)
    ));
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn query_preserves_parameters_and_decodes_typed_rows() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::new(
        &format!("http://{}/region", listener.local_addr().unwrap()),
        "fixture".into(),
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = String::from_utf8(read_request(&mut stream).await).unwrap();
        assert!(request.starts_with("POST /region/v0/pipes/page_views.json "));
        assert!(
            request
                .to_lowercase()
                .contains("authorization: bearer fixture")
        );
        assert!(request.ends_with("path=a%2Bb+%26+c"));
        let body = r#"{"rows":1,"data":[{"total":123}]}"#;
        stream
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    });
    #[derive(Deserialize)]
    struct Count {
        total: u64,
    }
    let page = client
        .query::<Count>("page_views", &[("path", "a+b & c")])
        .await
        .unwrap();
    assert_eq!(page.rows, 1);
    assert_eq!(page.data[0].total, 123);
    server.await.unwrap();
}

#[tokio::test]
async fn invalid_destinations_and_expired_mutations_never_send() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let other = Client::new("https://example.com", "fixture".into()).unwrap();
    let target = Url::parse(&origin).unwrap();
    assert!(matches!(
        other.get_json::<Value>(target.clone()).await,
        Err(Error::InvalidConfig(_))
    ));
    struct NeverEncode;
    impl Serialize for NeverEncode {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            panic!("invalid destinations must fail before encoding");
        }
    }
    assert!(matches!(
        other.post_ndjson_once(target.clone(), &[NeverEncode]).await,
        Err(Error::InvalidConfig(_))
    ));
    let expired = Client::new(&origin, "fixture".into())
        .unwrap()
        .with_deadline(Some(tokio::time::Instant::now()));
    assert!(matches!(
        expired.post_form_json_once::<Value>(target, &[]).await,
        Err(Error::DeadlineExceeded)
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn shared_queries_only_join_overlapping_calls_including_failures() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::with_options(
        &format!("http://{}", listener.local_addr().unwrap()),
        "fixture".into(),
        ClientOptions {
            concurrent_reads: 1,
            retry_delays: vec![],
            ..Default::default()
        },
    )
    .unwrap();
    let server = tokio::spawn(async move {
        for status in ["503 Unavailable", "200 OK", "200 OK"] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let req = read_request(&mut stream).await;
            assert!(req.ends_with(b"key=a%2Bb"));
            let body = r#"{"data":[7],"rows":1}"#;
            stream.write_all(format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
    });
    let query = client
        .shared_query::<u32>("page_views", &[("key", "a+b")])
        .unwrap();
    let (one, two) = tokio::join!(query.run(), query.run());
    let error = one.unwrap_err();
    assert!(matches!(
        *error,
        Error::Http {
            status: StatusCode::SERVICE_UNAVAILABLE,
            ..
        }
    ));
    assert!(Arc::ptr_eq(&error, &two.unwrap_err()));
    let (one, two) = tokio::join!(query.run(), query.run());
    let page = one.unwrap();
    assert!(Arc::ptr_eq(&page, &two.unwrap()));
    assert_eq!(page.data, vec![7]);
    // Cancel the initializer while waiting for capacity. The other reader
    // must be able to take over without waiting for another request.
    let slot = client.shared.interactive.acquire().await.unwrap();
    let mut first = Box::pin(query.run());
    let mut other = Box::pin(query.run());
    tokio::select! {
        biased;
        _ = &mut first => panic!("first read bypassed the occupied slot"),
        _ = &mut other => panic!("second read bypassed the occupied slot"),
        _ = std::future::ready(()) => {}
    }
    drop(first);
    drop(slot);
    let next = tokio::time::timeout(Duration::from_secs(1), other)
        .await
        .unwrap()
        .unwrap();
    assert!(!Arc::ptr_eq(&page, &next));
    server.await.unwrap();
    let stats = client.stats();
    assert_eq!(stats.attempts, 3);
    assert_eq!(stats.retries, 0);
    assert_eq!(stats.upload_bytes, 3 * 9);
    assert_eq!(stats.response_bytes, 3 * 21);
}

#[tokio::test]
async fn invalid_and_oversized_batches_never_reach_the_network() {
    let client = Client::with_options(
        "http://127.0.0.1:1",
        "fixture".into(),
        ClientOptions {
            max_upload_bytes: 3,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(matches!(
        client.append("events", &[1, 2]).await,
        Err(Error::UploadTooLarge { limit_bytes: 3 })
    ));
    assert!(matches!(
        client
            .post_encoded(
                client.endpoint("events").unwrap(),
                bytes::Bytes::from_static(b"123\n"),
                1
            )
            .await,
        Err(Error::UploadTooLarge { .. })
    ));
    let invalid = std::collections::BTreeMap::from([((1, 2), 1)]);
    assert!(matches!(
        client.append("events", &[invalid]).await,
        Err(Error::Encode(_))
    ));
    assert_eq!(client.stats(), ClientStats::default());
}

#[tokio::test]
async fn options_bound_admission_and_count_retries_across_clones() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let options = ClientOptions {
        concurrent_reads: 1,
        retry_delays: vec![Duration::ZERO],
        ..Default::default()
    };
    let client = Client::with_options(
        &format!("http://{}", listener.local_addr().unwrap()),
        "fixture".into(),
        options,
    )
    .unwrap();
    let server = tokio::spawn(async move {
        for status in ["503 Unavailable", "200 OK"] {
            let (mut socket, _) = listener.accept().await.unwrap();
            read_request(&mut socket).await;
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 {status}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }
    });
    let url = client.endpoint("events").unwrap();
    let slot = client.shared.interactive.acquire().await.unwrap();
    let short = client.clone().with_deadline(Some(
        tokio::time::Instant::now() + Duration::from_millis(10),
    ));
    assert!(matches!(
        short.get_json::<Value>(url.clone()).await,
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(client.stats().attempts, 0);
    drop(slot);
    client.clone().get_json::<Value>(url).await.unwrap();
    server.await.unwrap();
    assert_eq!(client.stats().attempts, 2);
    assert_eq!(client.stats().retries, 1);
}
