use super::*;
use tokio_tungstenite::tungstenite::error::UrlError;
use tokio_tungstenite::tungstenite::http::header;

async fn run_handshake_response(raw_resp: Vec<u8>) -> WsError {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let req = read_http_req(&mut sock).await;
        let accept = expected_accept_key(&extract_ws_key(&req));
        let rendered = String::from_utf8_lossy(&raw_resp).replace("{ACCEPT}", &accept);
        let _ = sock.write_all(rendered.as_bytes()).await;
        let _ = sock.flush().await;
    });
    let err = connect_deflate_websocket(&url, &[])
        .await
        .err()
        .expect("handshake must fail");
    server.await.unwrap();
    err
}

#[tokio::test]
async fn handshake_error_matrix() {
    // 1. Non-101 status code.
    let err = run_handshake_response(
        b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n".to_vec(),
    )
    .await;
    assert!(matches!(err, WsError::Io(_)), "403 got {err:?}");

    // 2. HTTP/1.0 101 must be rejected (RFC 6455 requires HTTP/1.1+).
    let err = run_handshake_response(
        b"HTTP/1.0 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {ACCEPT}\r\n\r\n".to_vec(),
    )
    .await;
    assert!(
        matches!(err, WsError::Protocol(ProtocolError::WrongHttpVersion)),
        "HTTP/1.0 got {err:?}"
    );

    // 3. Missing Upgrade: websocket header.
    let err = run_handshake_response(
        b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {ACCEPT}\r\n\r\n".to_vec(),
    )
    .await;
    assert!(
        matches!(err, WsError::Protocol(ProtocolError::MissingUpgradeWebSocketHeader)),
        "missing Upgrade got {err:?}"
    );

    // 4. Missing Connection: Upgrade header.
    let err = run_handshake_response(
        b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {ACCEPT}\r\n\r\n".to_vec(),
    )
    .await;
    assert!(
        matches!(err, WsError::Protocol(ProtocolError::MissingConnectionUpgradeHeader)),
        "missing Connection got {err:?}"
    );

    // 5. Missing Sec-WebSocket-Accept.
    let err = run_handshake_response(
        b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n".to_vec(),
    )
    .await;
    assert!(
        matches!(err, WsError::Protocol(ProtocolError::InvalidHeader(ref h)) if h == header::SEC_WEBSOCKET_ACCEPT),
        "missing Accept got {err:?}"
    );

    // 6. Wrong Sec-WebSocket-Accept.
    let err = run_handshake_response(
        b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: wrong==\r\n\r\n".to_vec(),
    )
    .await;
    assert!(
        matches!(err, WsError::Protocol(ProtocolError::SecWebSocketAcceptKeyMismatch)),
        "bad Accept got {err:?}"
    );

    // 7. Duplicate Sec-WebSocket-Accept (even if second matches!).
    let err = run_handshake_response(
        b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: bad==\r\nSec-WebSocket-Accept: {ACCEPT}\r\n\r\n".to_vec(),
    )
    .await;
    assert!(
        matches!(err, WsError::Protocol(ProtocolError::InvalidHeader(ref h)) if h == header::SEC_WEBSOCKET_ACCEPT),
        "duplicate Accept got {err:?}"
    );

    // 8. Unnegotiated extension.
    let err = run_handshake_response(
        b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {ACCEPT}\r\nSec-WebSocket-Extensions: x-unknown-ext\r\n\r\n".to_vec(),
    )
    .await;
    assert!(
        matches!(err, WsError::Protocol(ProtocolError::InvalidHeader(ref h)) if h == header::SEC_WEBSOCKET_EXTENSIONS),
        "unnegotiated ext got {err:?}"
    );

    // 9. Invalid RFC 7692 extension parameters.
    for bad_ext in [
        "permessage-deflate; server_no_context_takeover=1",
        "permessage-deflate; client_max_window_bits=15",
        "permessage-deflate; server_max_window_bits=7",
        "permessage-deflate; server_max_window_bits=16",
        "permessage-deflate; server_max_window_bits=08",
        "permessage-deflate; server_max_window_bits",
        "permessage-deflate; server_no_context_takeover; server_no_context_takeover",
        "permessage-deflate; unknown_param=1",
        "permessage-deflate, permessage-deflate",
        "permessage-deflate;",
        "",
    ] {
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Accept: {{ACCEPT}}\r\n\
             Sec-WebSocket-Extensions: {bad_ext}\r\n\r\n"
        );
        let err = run_handshake_response(resp.into_bytes()).await;
        assert!(
            matches!(err, WsError::Protocol(ProtocolError::InvalidHeader(ref h)) if h == header::SEC_WEBSOCKET_EXTENSIONS),
            "bad ext {bad_ext:?} got {err:?}"
        );
    }

    // 10. Unexpected Sec-WebSocket-Protocol.
    let err = run_handshake_response(
        b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {ACCEPT}\r\nSec-WebSocket-Protocol: chat\r\n\r\n".to_vec(),
    )
    .await;
    assert!(
        matches!(err, WsError::Protocol(ProtocolError::InvalidHeader(ref h)) if h == header::SEC_WEBSOCKET_PROTOCOL),
        "unexpected subprotocol got {err:?}"
    );

    // 11. Response headers > 64 KiB.
    let huge_hdr = format!(
        "HTTP/1.1 101 Switching Protocols\r\nX-Pad: {}\r\n\r\n",
        "A".repeat(70 * 1024)
    );
    let err = run_handshake_response(huge_hdr.into_bytes()).await;
    assert!(
        matches!(err, WsError::Io(ref e) if e.kind() == io::ErrorKind::InvalidData),
        "oversized headers got {err:?}"
    );

    // 12. Premature EOF during handshake.
    let err = run_handshake_response(b"HTTP/1.1 101 Switching Protocols\r\n".to_vec()).await;
    assert!(
        matches!(err, WsError::Protocol(ProtocolError::HandshakeIncomplete)),
        "EOF got {err:?}"
    );
}

#[test]
fn parse_deflate_extensions_accepts_valid_rfc7692_parameters() {
    assert_eq!(parse_deflate_extensions(&[]).unwrap(), (false, false));
    assert_eq!(
        parse_deflate_extensions(&["permessage-deflate".to_string()]).unwrap(),
        (true, false)
    );
    assert_eq!(
        parse_deflate_extensions(&[
            "permessage-deflate; server_no_context_takeover; client_no_context_takeover; server_max_window_bits=\"12\"".to_string()
        ])
        .unwrap(),
        (true, true)
    );
    assert_eq!(
        parse_deflate_extensions(&["permessage-deflate; server_max_window_bits=15".to_string()])
            .unwrap(),
        (true, false)
    );
}

#[tokio::test]
async fn handshake_timeout_returns_timed_out_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());

    let server = tokio::spawn(async move {
        let (_sock, _) = listener.accept().await.unwrap();
        // Hold connection open without sending HTTP 101.
        tokio::time::sleep(Duration::from_millis(400)).await;
    });

    let err = connect_deflate_websocket_with_timeout(&url, &[], Duration::from_millis(60))
        .await
        .err()
        .expect("silent server must trigger handshake timeout");
    assert!(
        matches!(err, WsError::Io(ref e) if e.kind() == io::ErrorKind::TimedOut),
        "expected TimedOut, got {err:?}"
    );
    server.await.unwrap();
}

#[tokio::test]
async fn connect_validates_url_and_extra_headers_before_network() {
    // Unsupported schemes fail before TCP.
    for bad_url in ["http://127.0.0.1:1/ws", "https://127.0.0.1:1/ws", "ftp://example.com"] {
        let err = connect_deflate_websocket(bad_url, &[])
            .await
            .err()
            .expect("bad scheme must fail");
        assert!(
            matches!(err, WsError::Url(UrlError::UnsupportedUrlScheme)),
            "{bad_url} got {err:?}"
        );
    }
    let err = connect_deflate_websocket("not a url", &[])
        .await
        .err()
        .expect("invalid url must fail");
    assert!(matches!(err, WsError::Url(UrlError::NoHostName)), "got {err:?}");

    // Bad extra headers fail BEFORE attempting TCP connect (use unreachable port 1;
    // must return InvalidInput, NOT ConnectionRefused).
    for (name, val) in [
        ("x-api-key", "bad\r\nInjected: 1"),
        ("x-api-key", "bad\nval"),
        ("x-api-key", "bad\0val"),
        ("", "val"),
        ("bad:name", "val"),
        ("bad name", "val"),
        ("Host", "evil.example"),
        ("Upgrade", "h2c"),
    ] {
        let err = connect_deflate_websocket("ws://127.0.0.1:1/ws", &[(name, val)])
            .await
            .err()
            .expect("bad extra header must fail");
        assert!(
            matches!(err, WsError::Io(ref e) if e.kind() == io::ErrorKind::InvalidInput),
            "header ({name:?}, {val:?}) got {err:?}"
        );
    }
}
