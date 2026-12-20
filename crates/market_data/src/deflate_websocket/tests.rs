use super::*;
use crate::recorder_websocket::{ReadyFrames, drain_ready_frames};
use flate2::{Compress, Compression, FlushCompress};
use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::net::TcpListener;

fn deflate_msg(comp: &mut Compress, plain: &[u8], reset_after: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(plain.len() + 64);
    let mut offset = 0usize;
    loop {
        let before_in = comp.total_in();
        let before_out = comp.total_out();
        out.reserve(1024);
        comp.compress_vec(&plain[offset..], &mut out, FlushCompress::Sync)
            .unwrap();
        let consumed = (comp.total_in() - before_in) as usize;
        let produced = (comp.total_out() - before_out) as usize;
        offset += consumed;
        if offset >= plain.len() && out.ends_with(&DEFLATE_TAIL) {
            break;
        }
        if consumed == 0 && produced == 0 {
            break;
        }
    }
    assert!(out.ends_with(&DEFLATE_TAIL));
    out.truncate(out.len() - DEFLATE_TAIL.len());
    if reset_after {
        comp.reset();
    }
    out
}

fn encode_server_frame(fin: bool, rsv1: bool, opcode: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 10);
    let mut b0 = opcode & 0x0f;
    if fin {
        b0 |= 0x80;
    }
    if rsv1 {
        b0 |= 0x40;
    }
    out.push(b0);
    let len = payload.len();
    if len < 126 {
        out.push(len as u8);
    } else if len <= u16::MAX as usize {
        out.push(126);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(127);
        out.extend_from_slice(&(len as u64).to_be_bytes());
    }
    out.extend_from_slice(payload);
    out
}

async fn accept_mock_ws(sock: &mut TcpStream, ext_reply: Option<&str>) -> String {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 1024];
    loop {
        let n = sock.read(&mut tmp).await.unwrap();
        buf.extend_from_slice(&tmp[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    let req = String::from_utf8(buf).unwrap();
    let key = req
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("sec-websocket-key")
                .then(|| v.trim().to_string())
        })
        .unwrap();
    let accept = expected_accept_key(&key);
    let mut resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n"
    );
    if let Some(ext) = ext_reply {
        resp.push_str(&format!("Sec-WebSocket-Extensions: {ext}\r\n"));
    }
    resp.push_str("\r\n");
    sock.write_all(resp.as_bytes()).await.unwrap();
    req
}

#[tokio::test]
async fn permessage_deflate_context_takeover_and_ready_frames_stamp() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());

    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let req = accept_mock_ws(&mut sock, Some("permessage-deflate")).await;
        assert!(req.contains("Sec-WebSocket-Extensions: permessage-deflate"));
        assert!(req.contains("x-api-key: demo-key"));

        let mut comp = Compress::new(Compression::default(), false);
        let m1 = r#"{"type":"M","topic":"predictOrderbook/1","data":{"asks":[[0.51,100.0],[0.52,200.0]],"bids":[[0.49,150.0]]}}"#;
        let m2 = r#"{"type":"M","topic":"predictOrderbook/1","data":{"asks":[[0.51,120.0],[0.52,200.0]],"bids":[[0.49,150.0]]}}"#;
        let m3 = r#"{"type":"M","topic":"predictOrderbook/1","data":{"asks":[[0.51,120.0],[0.52,250.0]],"bids":[[0.49,150.0]]}}"#;

        let c1 = deflate_msg(&mut comp, m1.as_bytes(), false);
        let c2 = deflate_msg(&mut comp, m2.as_bytes(), false);
        let c3 = deflate_msg(&mut comp, m3.as_bytes(), false);
        assert!(c2.len() < c1.len(), "expected sliding window compression: {} vs {}", c2.len(), c1.len());

        let mut batch = Vec::new();
        batch.extend_from_slice(&encode_server_frame(true, true, 0x1, &c1));
        batch.extend_from_slice(&encode_server_frame(true, true, 0x1, &c2));
        batch.extend_from_slice(&encode_server_frame(true, true, 0x1, &c3));
        sock.write_all(&batch).await.unwrap();
        sock.flush().await.unwrap();

        tokio::time::sleep(Duration::from_millis(90)).await;
        let m4 = r#"{"type":"M","topic":"heartbeat","data":1797692241903}"#;
        let c4 = deflate_msg(&mut comp, m4.as_bytes(), false);
        sock.write_all(&encode_server_frame(true, true, 0x1, &c4))
            .await
            .unwrap();
        sock.write_all(&encode_server_frame(true, false, 0x8, &1000u16.to_be_bytes()))
            .await
            .unwrap();
        sock.flush().await.unwrap();
    });

    let (mut ws, clock) = connect_deflate_websocket(&url, &[("x-api-key", "demo-key")])
        .await
        .unwrap();
    assert!(ws.deflate_enabled());

    let first = ws.next().await;
    let mut seen = Vec::new();
    drain_ready_frames(&mut ws, &clock, first, "Predict", |text, ts| {
        seen.push((text.to_string(), ts));
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(seen.len(), 3, "all 3 frames from one read must drain together");
    assert_eq!(seen[0].1, seen[1].1);
    assert_eq!(seen[1].1, seen[2].1);
    assert!(seen[0].0.contains("100.0"));
    assert!(seen[1].0.contains("120.0"));
    assert!(seen[2].0.contains("250.0"));

    let fourth = ws.next().await;
    let fourth_ts = clock.last_read_ns();
    assert!(
        fourth_ts - seen[0].1 >= 70_000_000,
        "later compressed frame must get a strictly newer receive timestamp"
    );
    let Message::Text(t4) = fourth.unwrap().unwrap() else {
        panic!("expected text");
    };
    assert!(t4.contains("heartbeat"));

    let closed = ws.next().await;
    let err = drain_ready_frames(&mut ws, &clock, closed, "Predict", |_, _| Ok(()))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Predict"), "{err:#}");
    server.await.unwrap();
}

#[tokio::test]
async fn fragmented_deflate_with_interleaved_ping_and_no_context_takeover() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());

    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let _ = accept_mock_ws(
            &mut sock,
            Some("permessage-deflate; server_no_context_takeover"),
        )
        .await;

        let mut comp = Compress::new(Compression::default(), false);
        let msg1 = "hello fragmented permessage-deflate world";
        let c1 = deflate_msg(&mut comp, msg1.as_bytes(), true);
        let mid = c1.len() / 2;

        let mut wire = Vec::new();
        wire.extend_from_slice(&encode_server_frame(false, true, 0x1, &c1[..mid]));
        wire.extend_from_slice(&encode_server_frame(true, false, 0x9, b"ping-1"));
        wire.extend_from_slice(&encode_server_frame(true, false, 0x0, &c1[mid..]));
        let msg2 = "second independent message after reset";
        let c2 = deflate_msg(&mut comp, msg2.as_bytes(), true);
        wire.extend_from_slice(&encode_server_frame(true, true, 0x1, &c2));
        sock.write_all(&wire).await.unwrap();
        sock.flush().await.unwrap();

        let mut pong_buf = [0u8; 32];
        let n = sock.read(&mut pong_buf).await.unwrap();
        assert!(n >= 6);
        assert_eq!(pong_buf[0] & 0x0f, 0xA, "expected Pong opcode");
        assert_eq!(pong_buf[1] & 0x80, 0x80, "client frames must be masked");
    });

    let (mut ws, clock) = connect_deflate_websocket(&url, &[]).await.unwrap();
    assert!(ws.deflate_enabled());
    assert!(ws.server_no_context_takeover);

    let first = ws.next().await;
    let mut texts = Vec::new();
    drain_ready_frames(&mut ws, &clock, first, "Predict", |text, _| {
        texts.push(text.to_string());
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(
        texts,
        vec![
            "hello fragmented permessage-deflate world",
            "second independent message after reset"
        ]
    );
    ws.send(Message::Text("ok".into())).await.unwrap();
    let mut ready = ReadyFrames::new();
    assert!(ready.next(&mut ws, &clock).is_none());
    server.await.unwrap();
}

#[test]
fn inflate_enforces_exact_message_cap_without_overshoot_and_accepts_boundary() {
    let mut comp = Compress::new(Compression::default(), false);
    let exact = vec![b'A'; 4096];
    let c_exact = deflate_msg(&mut comp, &exact, true);
    let mut dec = Decompress::new(false);
    let mut scratch = vec![0u8; INFLATE_SCRATCH_BYTES];
    let out =
        DeflateWebSocket::inflate_payload(&mut dec, &mut scratch, &c_exact, true, 4096).unwrap();
    assert_eq!(out.len(), 4096);

    let over = vec![b'B'; 4097];
    let c_over = deflate_msg(&mut comp, &over, true);
    let err = DeflateWebSocket::inflate_payload(&mut dec, &mut scratch, &c_over, true, 4096)
        .unwrap_err();
    assert!(
        matches!(err, WsError::Capacity(_)),
        "expected capacity error, got {err:?}"
    );

    // Corrupt DEFLATE bytes must fail with InvalidData.
    let mut dec_bad = Decompress::new(false);
    let err = DeflateWebSocket::inflate_payload(
        &mut dec_bad,
        &mut scratch,
        &[0xff, 0xff, 0xff, 0xff],
        false,
        4096,
    )
    .unwrap_err();
    assert!(matches!(err, WsError::Io(_)), "expected io InvalidData, got {err:?}");
}

#[test]
fn host_header_brackets_ipv6_literals() {
    assert_eq!(format_host_header("ws.predict.fun", 443, 443), "ws.predict.fun");
    assert_eq!(format_host_header("ws.predict.fun", 8443, 443), "ws.predict.fun:8443");
    assert_eq!(format_host_header("::1", 80, 80), "[::1]");
    assert_eq!(format_host_header("::1", 9000, 80), "[::1]:9000");
}

#[tokio::test]
async fn handles_byte_by_byte_handshake_pipelined_frame_and_rejects_one_byte_close() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());

    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            let n = sock.read(&mut tmp).await.unwrap();
            buf.extend_from_slice(&tmp[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let req = String::from_utf8(buf).unwrap();
        let key = req
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| v.trim().to_string())
            })
            .unwrap();
        let accept = expected_accept_key(&key);
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\n\
             Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
        );
        let mut comp = Compress::new(Compression::default(), false);
        let pipelined = deflate_msg(&mut comp, br#"{"pipelined":true}"#, false);
        let pipelined_frame = encode_server_frame(true, true, 0x1, &pipelined);

        // Drip handshake bytes slowly, then append the pipelined WS frame with the last chunk.
        let resp_bytes = resp.as_bytes();
        for chunk in resp_bytes[..resp_bytes.len() - 4].chunks(7) {
            sock.write_all(chunk).await.unwrap();
            sock.flush().await.unwrap();
        }
        let mut tail = Vec::new();
        tail.extend_from_slice(&resp_bytes[resp_bytes.len() - 4..]);
        tail.extend_from_slice(&pipelined_frame);
        sock.write_all(&tail).await.unwrap();
        // Send a malformed 1-byte Close frame (RFC 6455 §5.5.1 violation).
        sock.write_all(&encode_server_frame(true, false, 0x8, &[0x03]))
            .await
            .unwrap();
        sock.flush().await.unwrap();
    });

    let (mut ws, _clock) = connect_deflate_websocket(&url, &[]).await.unwrap();
    assert!(ws.deflate_enabled());
    let first = ws.next().await.unwrap().unwrap();
    assert_eq!(first, Message::Text(r#"{"pipelined":true}"#.into()));

    let err = ws.next().await.unwrap().unwrap_err();
    assert!(
        matches!(err, WsError::Protocol(ProtocolError::InvalidCloseSequence)),
        "expected InvalidCloseSequence, got {err:?}"
    );
    server.await.unwrap();
}

#[test]
fn inflate_resets_after_bfinal_frame_even_with_context_takeover() {
    // Frame 1 uses FlushCompress::Finish (BFINAL=1), which ends the DEFLATE
    // stream and returns Status::StreamEnd. Even with context takeover enabled,
    // the decompressor must reset so Frame 2 inflates cleanly.
    let mut comp_final = Compress::new(Compression::default(), false);
    let mut frame1 = Vec::new();
    let plain1 = br#"{"msg":"first-final"}"#;
    loop {
        frame1.reserve(64);
        let status = comp_final
            .compress_vec(
                &plain1[(comp_final.total_in() as usize)..],
                &mut frame1,
                FlushCompress::Finish,
            )
            .unwrap();
        if status == Status::StreamEnd {
            break;
        }
    }

    let mut comp_next = Compress::new(Compression::default(), false);
    let plain2 = br#"{"msg":"second-sync"}"#;
    let frame2 = deflate_msg(&mut comp_next, plain2, false);

    let mut dec = Decompress::new(false);
    let mut scratch = vec![0u8; INFLATE_SCRATCH_BYTES];
    let out1 =
        DeflateWebSocket::inflate_payload(&mut dec, &mut scratch, &frame1, false, 4096).unwrap();
    assert_eq!(out1, plain1);
    let out2 =
        DeflateWebSocket::inflate_payload(&mut dec, &mut scratch, &frame2, false, 4096).unwrap();
    assert_eq!(out2, plain2);
}

#[tokio::test]
async fn connect_rejects_crlf_in_extra_headers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    let err = connect_deflate_websocket(&url, &[("x-api-key", "bad\r\nInjected: 1")])
        .await
        .err()
        .expect("CRLF header must be rejected");
    assert!(
        matches!(err, WsError::Io(ref e) if e.kind() == io::ErrorKind::InvalidInput),
        "expected InvalidInput, got {err:?}"
    );
}
