use super::*;
use crate::replay::HistoricalMarketDataReader;
use flate2::{Compress, Compression, FlushCompress};
use monte_core::{InstrumentId, Side};
use monte_feed::{MarketDataUpdatePayload, SnapshotUpdate};
use monte_venues::predict::{DEFINITION_SCHEMA_VERSION, MarketDefinition};
use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const SAMPLE_TOKEN_ID: &str =
    "1812439457323149536895055853825982279216706053729150459362176992161558429696";

fn unique_temp_dir(label: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "monte-predict-{label}-{}-{nonce}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn sample_market_config(market_id: u64, slug: &str) -> MarketConfig {
    let instrument = predict::instrument_id(slug, "Up", SAMPLE_TOKEN_ID).unwrap();
    let def = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: instrument.clone(),
        market_id,
        token_id: SAMPLE_TOKEN_ID.to_string(),
        condition_id: "0x000401cdebd4199fa15647eb4cd6bf650bba0116c3d3a9000000000000000000"
            .to_string(),
        category_slug: slug.to_string(),
        protocol: "PREDICT".to_string(),
        kind: "prediction".to_string(),
        outcome: "Up".to_string(),
        quote: "USDT".to_string(),
        decimal_precision: 2,
        tick_size: "0.01".to_string(),
        fee_rate_bps: 200,
        maker_fee_bps: 0,
        neg_risk: false,
        yield_bearing: false,
    };
    let instrument_symbol = def.instrument_symbol().to_string();
    let definition_json = serde_json::to_string(&def).unwrap();
    MarketConfig {
        market_id,
        token_id: SAMPLE_TOKEN_ID.to_string(),
        instrument_symbol,
        instrument,
        definition_json,
    }
}

#[test]
fn parses_orderbook_heartbeat_and_response_frames() {
    let ob = r#"{
        "type": "M",
        "topic": "predictOrderbook/5329869",
        "data": {
            "version": 1,
            "marketId": 5329869,
            "updateTimestampMs": 1797692226814,
            "orderCount": 1018,
            "asks": [[0.5, 1608.0], [0.51, 1405.57]],
            "bids": [[0.49, 1049.97], [0.48, 1320.5]],
            "lastOrderSettled": {
                "id": "12111664380",
                "kind": "LIMIT",
                "marketId": 5329869,
                "outcome": "No",
                "price": "0.51",
                "side": "Bid"
            }
        }
    }"#;
    let ParsedFrame::Orderbook(msg) = parse_frame(ob).unwrap() else {
        panic!("expected orderbook");
    };
    assert_eq!(msg.market_id, 5329869);
    assert_eq!(msg.update_timestamp_ms, 1797692226814);
    assert_eq!(msg.timestamp_ns, 1_797_692_226_814_000_000);
    assert_eq!(msg.order_count, Some(1018));
    assert_eq!(msg.bids.len(), 2);
    assert_eq!(msg.asks.len(), 2);
    let los = msg.last_order_settled.unwrap();
    assert_eq!(los.id, "12111664380");
    assert_eq!(los.outcome, "No");
    assert_eq!(los.side, "Bid");

    let hb = r#"{"type":"M","topic":"heartbeat","data":1797692241903}"#;
    assert_eq!(parse_frame(hb).unwrap(), ParsedFrame::Heartbeat(1797692241903));

    let ack = r#"{"type":"R","requestId":1,"success":true,"notice":{"code":"compression_required","message":"Enable permessage-deflate"}}"#;
    let ParsedFrame::Response {
        request_id,
        success,
        notice_code,
        ..
    } = parse_frame(ack).unwrap()
    else {
        panic!("expected response");
    };
    assert_eq!(request_id, Some(1));
    assert!(success);
    assert_eq!(notice_code.as_deref(), Some("compression_required"));

    // Mismatched marketId must fail.
    let bad = r#"{"type":"M","topic":"predictOrderbook/1","data":{"marketId":2,"updateTimestampMs":1797692226814,"asks":[],"bids":[]}}"#;
    assert!(parse_frame(bad).is_err());

    // Out-of-range price and invalid size must fail with side context.
    let bad_ask = r#"{"type":"M","topic":"predictOrderbook/1","data":{"marketId":1,"updateTimestampMs":1797692226814,"asks":[[1.5,10.0]],"bids":[]}}"#;
    let err = parse_frame(bad_ask).unwrap_err();
    assert!(format!("{err:#}").contains("ask"), "{err:#}");
    let bad_bid = r#"{"type":"M","topic":"predictOrderbook/1","data":{"marketId":1,"updateTimestampMs":1797692226814,"asks":[],"bids":[[0.5,-1.0]]}}"#;
    let err = parse_frame(bad_bid).unwrap_err();
    assert!(format!("{err:#}").contains("bid"), "{err:#}");
}

#[test]
fn recorder_diffs_books_writes_minute_image_and_replays_consistently() {
    let root = unique_temp_dir("replay");
    let market = sample_market_config(5329869, "btc-updown-5m-1797692100");
    let instrument = InstrumentId::from(market.instrument.as_str());

    let cfg = Config {
        data_dir: root.join("predict"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        api_key: None,
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        markets: vec![market],
    };

    let r0_ns: i64 = now_timestamp_ns().unwrap() - 80_000_000_000;
    let t0_ms: i64 = (r0_ns / 1_000_000) - 50;
    let mut recorder = Recorder::new_at(cfg, r0_ns - 1_000_000).unwrap();

    // 1. Initial snapshot.
    recorder
        .handle_text(
            &format!(
                r#"{{"type":"M","topic":"predictOrderbook/5329869","data":{{"marketId":5329869,"updateTimestampMs":{t0_ms},"orderCount":10,"bids":[[0.49,100.0],[0.48,200.0]],"asks":[[0.50,150.0],[0.51,300.0]]}}}}"#
            ),
            r0_ns,
        )
        .unwrap();

    // 2. Stale updateTimestampMs must be dropped.
    recorder
        .handle_text(
            &format!(
                r#"{{"type":"M","topic":"predictOrderbook/5329869","data":{{"marketId":5329869,"updateTimestampMs":{},"orderCount":9,"bids":[[0.40,1.0]],"asks":[[0.60,1.0]]}}}}"#,
                t0_ms - 100
            ),
            r0_ns + 1_000_000,
        )
        .unwrap();

    // 3. Book shifts up across 0.50: 0.50 ask removed before 0.50 bid added.
    let t1_ms = t0_ms + 500;
    let r1_ns = r0_ns + 520_000_000;
    recorder
        .handle_text(
            &format!(
                r#"{{"type":"M","topic":"predictOrderbook/5329869","data":{{"marketId":5329869,"updateTimestampMs":{t1_ms},"orderCount":11,"bids":[[0.50,80.0],[0.49,100.0],[0.48,200.0]],"asks":[[0.51,250.0],[0.52,400.0]]}}}}"#
            ),
            r1_ns,
        )
        .unwrap();

    // 4. Identical book snapshot emits no redundant L2Update.
    let t2_ms = t1_ms + 500;
    let r2_ns = r1_ns + 500_000_000;
    recorder
        .handle_text(
            &format!(
                r#"{{"type":"M","topic":"predictOrderbook/5329869","data":{{"marketId":5329869,"updateTimestampMs":{t2_ms},"orderCount":11,"bids":[[0.50,80.0],[0.49,100.0],[0.48,200.0]],"asks":[[0.51,250.0],[0.52,400.0]]}}}}"#
            ),
            r2_ns,
        )
        .unwrap();

    // 5. Synthetic minute book image at +65s.
    let r_img_ns = r0_ns + 65_000_000_000;
    recorder.write_due_images(r_img_ns);

    // 6. One more update after the minute image.
    let t3_ms = t0_ms + 70_000;
    let r3_ns = r0_ns + 70_040_000_000;
    recorder
        .handle_text(
            &format!(
                r#"{{"type":"M","topic":"predictOrderbook/5329869","data":{{"marketId":5329869,"updateTimestampMs":{t3_ms},"orderCount":12,"bids":[[0.50,95.0],[0.49,100.0],[0.48,200.0]],"asks":[[0.51,250.0],[0.52,400.0]]}}}}"#
            ),
            r3_ns,
        )
        .unwrap();

    recorder.flush_live().unwrap();
    recorder.finish().unwrap();

    // Replay full window: expect 4 packets (init snapshot, diff, minute image, post-image diff).
    let source = HistoricalMarketDataReader::new(Some(root.clone())).unwrap();
    let full = source
        .load_packets(&instrument, r0_ns as u64, (r3_ns + 1) as u64)
        .unwrap();
    assert_eq!(full.len(), 4, "expected 4 packets, got {}", full.len());
    assert_eq!(full[0].updates()[0].timestamp(), r0_ns as u64);
    assert_eq!(
        full[0].updates()[0].header.venue_timestamp_ns,
        Some((t0_ms * 1_000_000) as u64)
    );
    assert_eq!(full[1].updates()[0].timestamp(), r1_ns as u64);
    // Removal of Sell 0.50 must precede Buy 0.50 addition.
    let u1 = full[1].updates();
    let multi = u1[0]
        .as_multi_level_book_update()
        .expect("expected MultiLevelBookUpdate");
    let first_change = &multi.updates[0];
    assert_eq!(first_change.side, Side::Sell);
    assert_eq!(first_change.price, 0.50);
    assert_eq!(first_change.qty_after, 0.0);

    // Minute image has venue_timestamp_ns == None (synthetic image).
    assert_eq!(full[2].updates()[0].timestamp(), r_img_ns as u64);
    assert_eq!(full[2].updates()[0].header.venue_timestamp_ns, None);
    assert!(matches!(
        full[2].updates()[0].payload,
        MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(_))
    ));

    // Minute-snapshot seed test: start replay AFTER minute image (at r_img_ns + 1s).
    // Replay must automatically look back and seed from the minute snapshot at r_img_ns,
    // NOT from r0_ns!
    let seeded = source
        .load_packets(&instrument, (r_img_ns + 1_000_000_000) as u64, (r3_ns + 1) as u64)
        .unwrap();
    assert_eq!(
        seeded.len(),
        2,
        "seeded replay should start from minute snapshot + post-image update"
    );
    assert_eq!(seeded[0].updates()[0].timestamp(), r_img_ns as u64);
    let MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap)) =
        &seeded[0].updates()[0].payload
    else {
        panic!("expected seeded BookSnapshot");
    };
    assert_eq!(snap.bids[0].price, 0.50);
    assert_eq!(snap.bids[0].quantity(), 80.0);
    assert_eq!(snap.asks[0].price, 0.51);
    assert_eq!(snap.asks[0].quantity(), 250.0);
    assert_eq!(seeded[1].updates()[0].timestamp(), r3_ns as u64);

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn live_ws_subscribes_per_market_echoes_heartbeat_and_exits_on_close() {
    let root = unique_temp_dir("ws_close");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());

    fn deflate_frame(comp: &mut Compress, text: &str) -> Vec<u8> {
        let mut out = Vec::new();
        let plain = text.as_bytes();
        let mut offset = 0;
        loop {
            let bi = comp.total_in();
            let bo = comp.total_out();
            out.reserve(512);
            comp.compress_vec(&plain[offset..], &mut out, FlushCompress::Sync)
                .unwrap();
            let ci = (comp.total_in() - bi) as usize;
            let co = (comp.total_out() - bo) as usize;
            offset += ci;
            if offset >= plain.len() && out.ends_with(&[0, 0, 0xff, 0xff]) {
                break;
            }
            if ci == 0 && co == 0 {
                break;
            }
        }
        out.truncate(out.len() - 4);
        let mut frame = vec![0x80 | 0x40 | 0x01];
        if out.len() < 126 {
            frame.push(out.len() as u8);
        } else {
            frame.push(126);
            frame.extend_from_slice(&(out.len() as u16).to_be_bytes());
        }
        frame.extend_from_slice(&out);
        frame
    }

    async fn read_client_text(sock: &mut tokio::net::TcpStream) -> String {
        let mut hdr = [0u8; 2];
        sock.read_exact(&mut hdr).await.unwrap();
        let len7 = (hdr[1] & 0x7f) as usize;
        let len = if len7 == 126 {
            let mut ext = [0u8; 2];
            sock.read_exact(&mut ext).await.unwrap();
            u16::from_be_bytes(ext) as usize
        } else {
            len7
        };
        let mut mask = [0u8; 4];
        sock.read_exact(&mut mask).await.unwrap();
        let mut data = vec![0u8; len];
        sock.read_exact(&mut data).await.unwrap();
        for (i, b) in data.iter_mut().enumerate() {
            *b ^= mask[i & 3];
        }
        String::from_utf8(data).unwrap()
    }

    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut req_buf = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            let n = sock.read(&mut tmp).await.unwrap();
            req_buf.extend_from_slice(&tmp[..n]);
            if req_buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let req = String::from_utf8(req_buf).unwrap();
        let key = req
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| v.trim().to_string())
            })
            .unwrap();
        let mut accept_in = format!("{key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
        let digest =
            ring::digest::digest(&ring::digest::SHA1_FOR_LEGACY_USE_ONLY, accept_in.as_bytes());
        let accept = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            digest.as_ref(),
        );
        accept_in.clear();
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\n\
             Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
        );
        sock.write_all(resp.as_bytes()).await.unwrap();

        // Expect 2 separate subscribe messages (1 topic each).
        let sub1: serde_json::Value = serde_json::from_str(&read_client_text(&mut sock).await).unwrap();
        let sub2: serde_json::Value = serde_json::from_str(&read_client_text(&mut sock).await).unwrap();
        assert_eq!(sub1["params"].as_array().unwrap().len(), 1);
        assert_eq!(sub2["params"].as_array().unwrap().len(), 1);

        let mut comp = Compress::new(Compression::default(), false);
        sock.write_all(&deflate_frame(&mut comp, r#"{"type":"R","requestId":1,"success":true}"#))
            .await
            .unwrap();
        sock.write_all(&deflate_frame(&mut comp, r#"{"type":"R","requestId":2,"success":true}"#))
            .await
            .unwrap();
        sock.write_all(&deflate_frame(
            &mut comp,
            r#"{"type":"M","topic":"predictOrderbook/101","data":{"marketId":101,"updateTimestampMs":1797692226000,"bids":[[0.45,50.0]],"asks":[[0.55,60.0]]}}"#,
        ))
        .await
        .unwrap();
        sock.write_all(&deflate_frame(
            &mut comp,
            r#"{"type":"M","topic":"heartbeat","data":1797692241903}"#,
        ))
        .await
        .unwrap();
        sock.flush().await.unwrap();

        // Expect heartbeat echo back from recorder.
        let hb: serde_json::Value = serde_json::from_str(&read_client_text(&mut sock).await).unwrap();
        assert_eq!(hb["method"], "heartbeat");
        assert_eq!(hb["data"], 1797692241903i64);

        // Close frame must stop the recorder with an error and finalize segments.
        sock.write_all(&[0x88, 0x02, 0x03, 0xe8]).await.unwrap();
        sock.flush().await.unwrap();
    });

    let m1 = sample_market_config(101, "btc-updown-5m-1797692100");
    let m2 = sample_market_config(102, "eth-updown-5m-1797692100");
    let inst1 = InstrumentId::from(m1.instrument.as_str());
    let cfg = Config {
        data_dir: root.join("predict"),
        ws_url: url,
        api_key: None,
        run_seconds: Some(Duration::from_secs(5)),
        segment_duration: Some(Duration::from_secs(900)),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        markets: vec![m1, m2],
    };

    let mut recorder = Recorder::new(cfg).unwrap();
    let run_err = recorder.run().await.unwrap_err();
    assert!(
        run_err.to_string().contains("closed"),
        "expected close error, got: {run_err:#}"
    );
    recorder.finish().unwrap();
    server.await.unwrap();

    // Finalized segment for market 101 must be readable via HistoricalMarketDataSource.
    let end_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
    let packets = HistoricalMarketDataReader::new(Some(root.clone()))
        .unwrap()
        .load_packets(&inst1, 0, end_ns)
        .unwrap();
    assert_eq!(packets.len(), 1);

    let _ = fs::remove_dir_all(&root);
}


#[test]
fn parses_escaped_strings_string_error_and_null_book_sides() {
    let escaped_obj_err = r#"{"type":"R","requestId":7,"success":false,"error":{"code":"BAD_TOPIC","message":"invalid \"topic\"\nline2"}}"#;
    let ParsedFrame::Response {
        request_id,
        success,
        error,
        ..
    } = parse_frame(escaped_obj_err).unwrap()
    else {
        panic!("expected response");
    };
    assert_eq!(request_id, Some(7));
    assert!(!success);
    assert_eq!(error.as_deref(), Some("BAD_TOPIC: invalid \"topic\"\nline2"));

    let escaped_str_err = r#"{"type":"R","requestId":8,"success":false,"error":"rate \"limit\" exceeded"}"#;
    let ParsedFrame::Response { error, .. } = parse_frame(escaped_str_err).unwrap() else {
        panic!("expected response");
    };
    assert_eq!(error.as_deref(), Some("rate \"limit\" exceeded"));

    let null_bids = r#"{"type":"M","topic":"predictOrderbook/1","data":{"marketId":1,"updateTimestampMs":1797692226814,"bids":null,"asks":[[0.55,10.0]],"lastOrderSettled":{"id":999,"price":0.55,"side":"Ask","outcome":"Yes","kind":"LIMIT"}}}"#;
    let ParsedFrame::Orderbook(msg) = parse_frame(null_bids).unwrap() else {
        panic!("expected orderbook");
    };
    assert!(msg.bids.is_empty());
    assert_eq!(msg.asks.len(), 1);
    let los = msg.last_order_settled.unwrap();
    assert_eq!(los.id, "999");
    assert_eq!(los.price, "0.55");
}

#[test]
fn empty_initial_book_defers_snapshot_until_first_non_empty_book() {
    let root = unique_temp_dir("empty-initial");
    let market = sample_market_config(5329901, "btc-updown-5m-1797695100");
    let instrument = InstrumentId::from(market.instrument.as_str());

    let cfg = Config {
        data_dir: root.join("predict"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        api_key: None,
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        markets: vec![market],
    };

    let t0 = 1_797_695_100_000_000_000i64;
    let mut recorder = Recorder::new_at(cfg, t0).unwrap();

    // Frame 1: pre-open empty book must NOT emit an empty Snapshot.
    recorder
        .handle_text(
            r#"{"type":"M","topic":"predictOrderbook/5329901","data":{"marketId":5329901,"updateTimestampMs":1797695100100,"bids":[],"asks":[]}}"#,
            t0 + 150_000_000,
        )
        .unwrap();
    // Frame 2: first real liquidity must emit a non-empty Snapshot so consumers seed immediately.
    recorder
        .handle_text(
            r#"{"type":"M","topic":"predictOrderbook/5329901","data":{"marketId":5329901,"updateTimestampMs":1797695101000,"bids":[[0.49,100.0]],"asks":[[0.51,120.0]]}}"#,
            t0 + 1_050_000_000,
        )
        .unwrap();
    // Frame 3: subsequent change emits L2Update.
    recorder
        .handle_text(
            r#"{"type":"M","topic":"predictOrderbook/5329901","data":{"marketId":5329901,"updateTimestampMs":1797695102000,"bids":[[0.49,150.0]],"asks":[[0.51,120.0]]}}"#,
            t0 + 2_050_000_000,
        )
        .unwrap();
    recorder.flush_live().unwrap();
    recorder.finish().unwrap();

    let packets = HistoricalMarketDataReader::new(Some(root.clone()))
        .unwrap()
        .load_packets(&instrument, t0 as u64, (t0 + 5_000_000_000) as u64)
        .unwrap();
    assert_eq!(packets.len(), 2);
    match &packets[0].updates()[0].payload {
        MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap)) => {
            assert_eq!(snap.bids.len(), 1);
            assert_eq!(snap.asks.len(), 1);
            assert_eq!(snap.bids[0].price, 0.49);
            assert_eq!(snap.asks[0].price, 0.51);
        }
        other => panic!("expected non-empty BookSnapshot on first liquidity, got {other:?}"),
    }
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn recorder_rejects_empty_market_list() {
    let root = unique_temp_dir("empty-markets");
    let cfg = Config {
        data_dir: root.join("predict"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        api_key: None,
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        markets: Vec::new(),
    };
    let err = Recorder::new(cfg).err().expect("empty markets must fail");
    assert!(err.to_string().contains("no Predict market"), "{err:#}");
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn mid_batch_close_frame_flushes_preceding_orderbook_and_failed_ack_exits() {
    let root = unique_temp_dir("mid-batch-close");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());

    fn deflate_frame(comp: &mut Compress, text: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(text.len() + 64);
        let mut offset = 0usize;
        let plain = text.as_bytes();
        loop {
            let before_in = comp.total_in();
            let before_out = comp.total_out();
            out.reserve(1024);
            comp.compress_vec(&plain[offset..], &mut out, FlushCompress::Sync)
                .unwrap();
            let consumed = (comp.total_in() - before_in) as usize;
            let produced = (comp.total_out() - before_out) as usize;
            offset += consumed;
            if offset >= plain.len() && out.ends_with(&[0x00, 0x00, 0xff, 0xff]) {
                break;
            }
            if consumed == 0 && produced == 0 {
                break;
            }
        }
        out.truncate(out.len() - 4);
        let mut frame = vec![0x80 | 0x40 | 0x1];
        if out.len() < 126 {
            frame.push(out.len() as u8);
        } else {
            frame.push(126);
            frame.extend_from_slice(&(out.len() as u16).to_be_bytes());
        }
        frame.extend_from_slice(&out);
        frame
    }

    async fn accept_ws(sock: &mut tokio::net::TcpStream) {
        let mut req_buf = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            let n = sock.read(&mut tmp).await.unwrap();
            req_buf.extend_from_slice(&tmp[..n]);
            if req_buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let req = String::from_utf8(req_buf).unwrap();
        let key = req
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| v.trim().to_string())
            })
            .unwrap();
        let accept_in = format!("{key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
        let digest =
            ring::digest::digest(&ring::digest::SHA1_FOR_LEGACY_USE_ONLY, accept_in.as_bytes());
        let accept = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            digest.as_ref(),
        );
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\n\
             Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
        );
        sock.write_all(resp.as_bytes()).await.unwrap();
    }

    let server = tokio::spawn(async move {
        // Connection 1: send orderbook + Close frame in ONE TCP write.
        let (mut sock, _) = listener.accept().await.unwrap();
        accept_ws(&mut sock).await;
        let mut sub_drain = [0u8; 256];
        let _ = sock.read(&mut sub_drain).await.unwrap();
        let mut comp = Compress::new(Compression::default(), false);
        let mut batch = Vec::new();
        batch.extend_from_slice(&deflate_frame(
            &mut comp,
            r#"{"type":"M","topic":"predictOrderbook/201","data":{"marketId":201,"updateTimestampMs":1797692226000,"bids":[[0.44,80.0]],"asks":[[0.56,90.0]]}}"#,
        ));
        batch.extend_from_slice(&[0x88, 0x02, 0x03, 0xe8]);
        sock.write_all(&batch).await.unwrap();
        sock.flush().await.unwrap();

        // Connection 2: send failed subscribe ack with escaped quote.
        let (mut sock2, _) = listener.accept().await.unwrap();
        accept_ws(&mut sock2).await;
        let _ = sock2.read(&mut sub_drain).await.unwrap();
        let mut comp2 = Compress::new(Compression::default(), false);
        sock2
            .write_all(&deflate_frame(
                &mut comp2,
                r#"{"type":"R","requestId":1,"success":false,"error":{"code":"FORBIDDEN","message":"bad \"key\""}}"#,
            ))
            .await
            .unwrap();
        sock2.flush().await.unwrap();
    });

    // Test 1: mid-batch Close frame must still flush the orderbook row to Avro!
    let m1 = sample_market_config(201, "btc-updown-5m-1797692100");
    let inst1 = InstrumentId::from(m1.instrument.as_str());
    let cfg1 = Config {
        data_dir: root.join("predict"),
        ws_url: url.clone(),
        api_key: None,
        run_seconds: Some(Duration::from_secs(5)),
        segment_duration: Some(Duration::from_secs(900)),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        markets: vec![m1],
    };
    let mut rec1 = Recorder::new(cfg1).unwrap();
    assert!(rec1.run().await.is_err());
    rec1.finish().unwrap();

    let end_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
    let packets = HistoricalMarketDataReader::new(Some(root.clone()))
        .unwrap()
        .load_packets(&inst1, 0, end_ns)
        .unwrap();
    assert_eq!(
        packets.len(),
        1,
        "orderbook frame in same TCP read as Close frame must not be dropped"
    );

    // Test 2: failed subscribe ack must exit with error carrying unescaped detail.
    let m2 = sample_market_config(202, "eth-updown-5m-1797692100");
    let cfg2 = Config {
        data_dir: root.join("predict-err"),
        ws_url: url,
        api_key: None,
        run_seconds: Some(Duration::from_secs(5)),
        segment_duration: Some(Duration::from_secs(900)),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        markets: vec![m2],
    };
    let mut rec2 = Recorder::new(cfg2).unwrap();
    let err = rec2.run().await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("FORBIDDEN") && msg.contains("bad \"key\""), "{msg}");
    rec2.finish().unwrap();

    server.await.unwrap();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn hot_add_refresh_config_subscribes_new_market_individually() {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    #[derive(Default)]
    struct VecSink(Vec<String>);
    impl Sink<Message> for VecSink {
        type Error = WsError;
        fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
            Poll::Ready(Ok(()))
        }
        fn start_send(mut self: Pin<&mut Self>, item: Message) -> Result<(), WsError> {
            if let Message::Text(t) = item {
                self.0.push(t.to_string());
            }
            Ok(())
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
            Poll::Ready(Ok(()))
        }
    }

    let root = unique_temp_dir("hot-add");
    let m1 = sample_market_config(301, "btc-updown-5m-1797692100");
    let m2 = sample_market_config(302, "eth-updown-5m-1797692100");
    let inst2 = InstrumentId::from(m2.instrument.as_str());

    let cfg = Config {
        data_dir: root.join("predict"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        api_key: None,
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        markets: vec![m1.clone()],
    };
    let mut recorder = Recorder::new(cfg.clone()).unwrap();
    let mut sink = VecSink::default();

    let mut refreshed = cfg;
    refreshed.markets.push(m2);
    recorder.refresh_config(&mut sink, refreshed).await.unwrap();

    assert_eq!(sink.0.len(), 1, "must subscribe only to newly added market");
    let sub: serde_json::Value = serde_json::from_str(&sink.0[0]).unwrap();
    assert_eq!(sub["method"], "subscribe");
    assert_eq!(sub["params"], json!(["predictOrderbook/302"]));

    let ts = now_timestamp_ns().unwrap();
    recorder
        .handle_text(
            r#"{"type":"M","topic":"predictOrderbook/302","data":{"marketId":302,"updateTimestampMs":1797692226000,"bids":[[0.30,50.0]],"asks":[[0.32,60.0]]}}"#,
            ts,
        )
        .unwrap();
    recorder.finish().unwrap();

    let packets = HistoricalMarketDataReader::new(Some(root.clone()))
        .unwrap()
        .load_packets(&inst2, 0, (ts + 60_000_000_000) as u64)
        .unwrap();
    assert_eq!(packets.len(), 1);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn empty_book_after_sync_emits_removals_skips_empty_minute_image_and_reseeds_on_recovery() {
    let dir = unique_temp_dir("empty-book-recovery");
    let market = sample_market_config(5329869, "btc-updown-5m-1797692400");
    let instrument = InstrumentId::from(market.instrument.as_str());
    let start_ns = 1_797_692_400_000_000_000i64;
    let config = Config {
        data_dir: dir.join("predict"),
        ws_url: "ws://127.0.0.1:0".to_string(),
        api_key: None,
        run_seconds: None,
        segment_duration: None,
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        markets: vec![market],
    };

    let mut recorder = Recorder::new_at(config, start_ns).unwrap();

    // 1. Initial non-empty book seeds with Snapshot.
    let f1 = r#"{"type":"M","topic":"predictOrderbook/5329869","data":{"marketId":5329869,"updateTimestampMs":1797692401000,"bids":[[0.48,100]],"asks":[[0.52,150]]}}"#;
    recorder.handle_text(f1, start_ns + 1_000_000_000).unwrap();
    recorder.flush_live().unwrap();

    // 2. Book empties completely -> emits L2Update removals and marks unsynced.
    let f2 = r#"{"type":"M","topic":"predictOrderbook/5329869","data":{"marketId":5329869,"updateTimestampMs":1797692410000,"bids":[],"asks":[]}}"#;
    recorder.handle_text(f2, start_ns + 10_000_000_000).unwrap();
    recorder.flush_live().unwrap();

    // 3. Minute image tick fires while empty -> must NOT emit an empty Snapshot.
    recorder.write_due_images(start_ns + 65_000_000_000);
    recorder.flush_live().unwrap();

    // 4. Liquidity returns -> immediately emits a fresh Snapshot (not L2Update).
    let f3 = r#"{"type":"M","topic":"predictOrderbook/5329869","data":{"marketId":5329869,"updateTimestampMs":1797692470000,"bids":[[0.49,200]],"asks":[[0.51,250]]}}"#;
    recorder.handle_text(f3, start_ns + 70_000_000_000).unwrap();
    recorder.flush_live().unwrap();
    recorder.finish().unwrap();

    let reader = HistoricalMarketDataReader::new(Some(dir.clone())).unwrap();
    let packets = reader
        .load_packets(
            &instrument,
            start_ns as u64,
            (start_ns + 80_000_000_000) as u64,
        )
        .unwrap();
    // Expect: Snapshot (t+1s), L2Update removals (t+10s), Snapshot recovery (t+70s);
    // NO synthetic empty Snapshot at t+65s.
    assert_eq!(packets.len(), 3);
    assert!(packets[0].updates()[0].as_book_snapshot().is_some());
    assert!(packets[1].updates()[0].as_book_snapshot().is_none());
    let recovery = packets[2].updates()[0]
        .as_book_snapshot()
        .expect("liquidity recovery after empty book must emit a fresh Snapshot");
    assert_eq!(recovery.bids.len(), 1);
    assert_eq!(recovery.asks.len(), 1);
    assert_eq!(recovery.bids[0].price, 0.49);
    assert_eq!(recovery.asks[0].price, 0.51);

    let _ = std::fs::remove_dir_all(&dir);
}
