use super::*;
use crate::replay::HistoricalMarketDataReader;
use crate::test_env::with_env;
use flate2::{Compress, Compression};
use monte_core::InstrumentId;
use monte_venues::predict::MarketId;
use std::collections::{BTreeSet, HashSet};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::net::TcpListener;

#[test]
fn parse_frame_edge_cases_and_duplicate_price_zero_removal() {
    // 1. Negative updateTimestampMs, overflow, and 0 on non-empty books must fail;
    //    updateTimestampMs == 0 on an empty pre-open book (live Predict.fun sentinel) is allowed.
    for ts in [-1i64, -1797692226814, (i64::MAX / 1_000_000) + 1] {
        let frame = format!(
            r#"{{"type":"M","topic":"predictOrderbook/1","data":{{"marketId":1,"updateTimestampMs":{ts},"bids":[],"asks":[]}}}}"#
        );
        assert!(
            parse_frame(&frame).is_err(),
            "updateTimestampMs={ts} must be rejected"
        );
    }
    let zero_non_empty = r#"{"type":"M","topic":"predictOrderbook/1","data":{"marketId":1,"updateTimestampMs":0,"bids":[[0.49,10.0]],"asks":[]}}"#;
    assert!(
        parse_frame(zero_non_empty).is_err(),
        "updateTimestampMs=0 with non-empty book must be rejected"
    );
    let zero_empty = r#"{"type":"M","topic":"predictOrderbook/1","data":{"marketId":1,"updateTimestampMs":0,"bids":[],"asks":[]}}"#;
    let ParsedFrame::Orderbook(empty_preopen) = parse_frame(zero_empty).unwrap() else {
        panic!("expected empty pre-open orderbook");
    };
    assert_eq!(empty_preopen.update_timestamp_ms, 0);
    assert!(empty_preopen.bids.is_empty() && empty_preopen.asks.is_empty());

    // 2. Boundary prices 0.0 and 1.0 must fail on both sides.
    for (bids, asks) in [
        ("[[0.0,10.0]]", "[]"),
        ("[[1.0,10.0]]", "[]"),
        ("[]", "[[0.0,10.0]]"),
        ("[]", "[[1.0,10.0]]"),
    ] {
        let frame = format!(
            r#"{{"type":"M","topic":"predictOrderbook/1","data":{{"marketId":1,"updateTimestampMs":1797692226814,"bids":{bids},"asks":{asks}}}}}"#
        );
        assert!(
            parse_frame(&frame).is_err(),
            "boundary price bids={bids} asks={asks} must be rejected"
        );
    }

    // 3. Duplicate price followed by size == 0.0 in the same frame removes the price.
    let dup_zero = r#"{"type":"M","topic":"predictOrderbook/1","data":{"marketId":1,"updateTimestampMs":1797692226814,"bids":[[0.49,100.0],[0.48,200.0],[0.49,0.0]],"asks":[[0.51,150.0],[0.51,0.0],[0.52,50.0]]}}"#;
    let ParsedFrame::Orderbook(msg) = parse_frame(dup_zero).unwrap() else {
        panic!("expected orderbook");
    };
    assert_eq!(msg.bids.len(), 1);
    assert_eq!(msg.bids[0].price, 0.48);
    assert_eq!(msg.asks.len(), 1);
    assert_eq!(msg.asks[0].price, 0.52);

    // 4. Non-numeric topic, marketId > i64::MAX, missing data, bad JSON.
    let too_big = (i64::MAX as u64) + 1;
    for bad in [
        r#"{"type":"M","topic":"predictOrderbook/abc","data":{"marketId":1,"updateTimestampMs":1797692226814,"bids":[],"asks":[]}}"#.to_string(),
        format!(r#"{{"type":"M","topic":"predictOrderbook/{too_big}","data":{{"marketId":{too_big},"updateTimestampMs":1797692226814,"bids":[],"asks":[]}}}}"#),
        r#"{"type":"M","topic":"predictOrderbook/1"}"#.to_string(),
        r#"{"type":"M","topic":"heartbeat"}"#.to_string(),
        "{not valid json".to_string(),
    ] {
        assert!(parse_frame(&bad).is_err(), "expected error for {bad}");
    }
}

#[test]
fn config_from_env_requires_segment_spool_and_disconnect_writes_spool_json() {
    let root = unique_temp_dir("spool-e2e");
    let spool_dir = root.join("spool");
    fs::create_dir_all(&spool_dir).unwrap();
    let spool_str = spool_dir.to_string_lossy().to_string();

    // 1. Missing MARKET_DATA_SEGMENT_SPOOL must fail in Config::from_env().
    with_env(&[("MARKET_DATA_SEGMENT_SPOOL", None)], || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let err = rt.block_on(Config::from_env()).unwrap_err();
        assert!(
            format!("{err:#}").contains("MARKET_DATA_SEGMENT_SPOOL"),
            "got {err:#}"
        );
    });

    // 2. Real WS disconnect writes Avro segment AND emits valid MARKET_DATA_SEGMENT_SPOOL JSON.
    with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some(&spool_str))], || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}/ws", listener.local_addr().unwrap());

            let server = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let _ = accept_ws_request(&mut sock).await;
                let _ = read_client_text(&mut sock).await;
                let mut comp = Compress::new(Compression::default(), false);
                sock.write_all(&deflate_frame(
                    &mut comp,
                    r#"{"type":"R","requestId":1,"success":true}"#,
                ))
                .await
                .unwrap();
                sock.write_all(&deflate_frame(
                    &mut comp,
                    r#"{"type":"M","topic":"predictOrderbook/401","data":{"marketId":401,"updateTimestampMs":1797692226000,"bids":[[0.46,40.0]],"asks":[[0.54,50.0]]}}"#,
                ))
                .await
                .unwrap();
                sock.flush().await.unwrap();
                // Abrupt TCP EOF (fail-fast disconnect).
                drop(sock);
            });

            let m = sample_market_config(401, "btc-updown-5m-1797692100");
            let cfg = Config {
                data_dir: root.join("predict"),
                ws_url: url,
                api_key: None,
                run_seconds: Some(Duration::from_secs(5)),
                segment_duration: Some(Duration::from_secs(900)),
                avro_codec: crate::recorder_common::AvroCodecChoice::Null,
                markets: vec![m],
            };
            let mut recorder = Recorder::new(cfg).unwrap();
            assert!(recorder.run().await.is_err());
            recorder.finish().unwrap();
            server.await.unwrap();
        });
    });

    let spool_files: Vec<PathBuf> = fs::read_dir(&spool_dir)
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("json"))
        .collect();
    assert_eq!(
        spool_files.len(),
        1,
        "disconnect finalize must write exactly one spool JSON event, got {spool_files:?}"
    );
    let event: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&spool_files[0]).unwrap()).unwrap();
    assert_eq!(event["schema_version"], 1);
    assert!(
        event["local_path"]
            .as_str()
            .unwrap()
            .contains("/predict/events/401/"),
        "unexpected spool local_path: {event}"
    );
    assert!(event["segment_start_ns"].as_i64().unwrap() > 0);
    assert!(event["segment_end_ns"].as_i64().unwrap() >= event["segment_start_ns"].as_i64().unwrap());

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn silence_limit_exits_with_error_and_finalizes_segment() {
    let root = unique_temp_dir("silence-limit");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());

    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let _ = accept_ws_request(&mut sock).await;
        let _ = read_client_text(&mut sock).await;
        let mut comp = Compress::new(Compression::default(), false);
        sock.write_all(&deflate_frame(
            &mut comp,
            r#"{"type":"R","requestId":1,"success":true}"#,
        ))
        .await
        .unwrap();
        sock.write_all(&deflate_frame(
            &mut comp,
            r#"{"type":"M","topic":"predictOrderbook/402","data":{"marketId":402,"updateTimestampMs":1797692226000,"bids":[[0.46,40.0]],"asks":[[0.54,50.0]]}}"#,
        ))
        .await
        .unwrap();
        sock.flush().await.unwrap();
        // Stay open and completely silent until the recorder hits silence_limit.
        tokio::time::sleep(Duration::from_millis(500)).await;
    });

    let m = sample_market_config(402, "btc-updown-5m-1797692100");
    let inst = InstrumentId::from(m.instrument.as_str());
    let cfg = Config {
        data_dir: root.join("predict"),
        ws_url: url,
        api_key: None,
        run_seconds: Some(Duration::from_secs(5)),
        segment_duration: Some(Duration::from_secs(900)),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        markets: vec![m],
    };
    let mut recorder = Recorder::new(cfg).unwrap();
    recorder.silence_limit = Duration::from_millis(80);
    recorder.rotate_tick_interval = Duration::from_millis(20);

    let err = recorder.run().await.unwrap_err();
    assert!(
        err.to_string().contains("silent"),
        "expected silence timeout error, got {err:#}"
    );
    recorder.finish().unwrap();
    server.await.unwrap();

    let end_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
    let packets = HistoricalMarketDataReader::new(Some(root.clone()))
        .unwrap()
        .load_packets(&inst, 0, end_ns)
        .unwrap();
    assert_eq!(packets.len(), 1);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn pending_subscribes_ack_timeout_exits_with_error() {
    let root = unique_temp_dir("ack-timeout");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());

    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let _ = accept_ws_request(&mut sock).await;
        let _ = read_client_text(&mut sock).await;
        // Send heartbeats so silence_limit does NOT fire, while NEVER sending subscribe ACK!
        let mut comp = Compress::new(Compression::default(), false);
        for i in 0..8 {
            let hb = format!(r#"{{"type":"M","topic":"heartbeat","data":{}}}"#, 1000 + i);
            if sock.write_all(&deflate_frame(&mut comp, &hb)).await.is_err() {
                break;
            }
            let _ = sock.flush().await;
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    });

    let m = sample_market_config(403, "btc-updown-5m-1797692100");
    let cfg = Config {
        data_dir: root.join("predict"),
        ws_url: url,
        api_key: None,
        run_seconds: Some(Duration::from_secs(5)),
        segment_duration: Some(Duration::from_secs(900)),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        markets: vec![m],
    };
    let mut recorder = Recorder::new(cfg).unwrap();
    recorder.silence_limit = Duration::from_secs(5);
    recorder.ack_timeout = Duration::from_millis(70);
    recorder.rotate_tick_interval = Duration::from_millis(20);

    let err = recorder.run().await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("timed out waiting for ACK") && msg.contains("403"),
        "expected ACK timeout error for market 403, got: {msg}"
    );
    recorder.finish().unwrap();
    server.await.unwrap();
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn same_tcp_read_batches_multiple_l2_updates_and_run_seconds_exits_cleanly() {
    let root = unique_temp_dir("batch-and-run-seconds");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());

    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let _ = accept_ws_request(&mut sock).await;
        let _ = read_client_text(&mut sock).await;

        let mut comp = Compress::new(Compression::default(), false);
        let mut batch = Vec::new();
        batch.extend_from_slice(&deflate_frame(
            &mut comp,
            r#"{"type":"R","requestId":1,"success":true}"#,
        ));
        batch.extend_from_slice(&deflate_frame(
            &mut comp,
            r#"{"type":"M","topic":"predictOrderbook/404","data":{"marketId":404,"updateTimestampMs":1797692226000,"bids":[[0.45,50.0]],"asks":[[0.55,60.0]]}}"#,
        ));
        batch.extend_from_slice(&deflate_frame(
            &mut comp,
            r#"{"type":"M","topic":"predictOrderbook/404","data":{"marketId":404,"updateTimestampMs":1797692226100,"bids":[[0.45,75.0]],"asks":[[0.55,60.0]]}}"#,
        ));
        batch.extend_from_slice(&deflate_frame(
            &mut comp,
            r#"{"type":"M","topic":"predictOrderbook/404","data":{"marketId":404,"updateTimestampMs":1797692226200,"bids":[[0.46,90.0],[0.45,75.0]],"asks":[[0.55,60.0]]}}"#,
        ));
        sock.write_all(&batch).await.unwrap();
        sock.flush().await.unwrap();
        // Keep connection open past run_seconds so recorder exits cleanly on timer.
        tokio::time::sleep(Duration::from_millis(350)).await;
    });

    let m = sample_market_config(404, "btc-updown-5m-1797692100");
    let inst = InstrumentId::from(m.instrument.as_str());
    let cfg = Config {
        data_dir: root.join("predict"),
        ws_url: url,
        api_key: None,
        run_seconds: Some(Duration::from_millis(180)),
        segment_duration: Some(Duration::from_secs(900)),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        markets: vec![m],
    };
    let mut recorder = Recorder::new(cfg).unwrap();
    recorder
        .run()
        .await
        .expect("run_seconds expiration must exit cleanly with Ok(())");
    recorder.finish().unwrap();
    server.await.unwrap();

    let end_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
    let packets = HistoricalMarketDataReader::new(Some(root.clone()))
        .unwrap()
        .load_packets(&inst, 0, end_ns)
        .unwrap();
    // All 3 frames arrived in one TCP read and share one receivedTimestampNs,
    // so replay coalesces them into 1 packet containing 1 Snapshot + 2 L2Updates.
    assert_eq!(packets.len(), 1, "same-TCP-read frames must coalesce into 1 packet");
    let updates = packets[0].updates();
    assert_eq!(updates.len(), 3, "expect Snapshot + 2 L2Updates in the batch");
    let ts0 = updates[0].timestamp();
    assert_eq!(updates[1].timestamp(), ts0);
    assert_eq!(updates[2].timestamp(), ts0);
    assert!(updates[0].as_book_snapshot().is_some());
    assert!(updates[1].as_multi_level_book_update().is_some());
    assert!(updates[2].as_multi_level_book_update().is_some());
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn refresh_config_removes_markets_unsubscribes_closes_writers_and_ignores_ws_url_change() {
    let root = unique_temp_dir("refresh-remove");
    let m1 = sample_market_config(501, "btc-updown-5m-1797692100");
    let m2 = sample_market_config(502, "eth-updown-5m-1797692100");
    let m3 = sample_market_config(503, "sol-updown-5m-1797692100");
    let inst1 = InstrumentId::from(m1.instrument.as_str());
    let inst3 = InstrumentId::from(m3.instrument.as_str());

    let start_ns = 1_797_692_100_000_000_000i64;
    let cfg = Config {
        data_dir: root.join("predict"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        api_key: None,
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        markets: vec![m1, m2],
    };
    let mut recorder = Recorder::new_at(cfg.clone(), start_ns).unwrap();
    let mut sink = VecSink::default();

    // Seed market 501 with a book snapshot.
    recorder
        .handle_text(
            r#"{"type":"M","topic":"predictOrderbook/501","data":{"marketId":501,"updateTimestampMs":1797692101000,"bids":[[0.49,100.0]],"asks":[[0.51,100.0]]}}"#,
            start_ns + 1_000_000_000,
        )
        .unwrap();
    recorder.flush_live().unwrap();

    // 1. ws_url change must be ignored without touching markets or sending frames.
    recorder
        .refresh_config(
            &mut sink,
            ConfigRefresh {
                ws_url: "ws://127.0.0.1:9999".to_string(),
                desired_ids: BTreeSet::from([503]),
                added_markets: vec![m3.clone()],
            },
        )
        .await
        .unwrap();
    assert!(sink.0.is_empty());
    assert!(recorder.markets.contains_key(&501));
    assert!(recorder.markets.contains_key(&502));
    assert!(!recorder.markets.contains_key(&503));

    // 2. Rollover: remove 501 & 502, add 503.
    recorder
        .refresh_config(
            &mut sink,
            ConfigRefresh {
                ws_url: cfg.ws_url,
                desired_ids: BTreeSet::from([503]),
                added_markets: vec![m3],
            },
        )
        .await
        .unwrap();

    // Expect 2 individual unsubscribe frames (sorted: 501, 502) + 1 subscribe frame (503).
    assert_eq!(sink.0.len(), 3, "sent frames: {:?}", sink.0);
    let u1: serde_json::Value = serde_json::from_str(&sink.0[0]).unwrap();
    let u2: serde_json::Value = serde_json::from_str(&sink.0[1]).unwrap();
    let s3: serde_json::Value = serde_json::from_str(&sink.0[2]).unwrap();
    assert_eq!(u1["method"], "unsubscribe");
    assert_eq!(u1["params"], json!(["predictOrderbook/501"]));
    assert_eq!(u2["method"], "unsubscribe");
    assert_eq!(u2["params"], json!(["predictOrderbook/502"]));
    assert_eq!(s3["method"], "subscribe");
    assert_eq!(s3["params"], json!(["predictOrderbook/503"]));

    assert!(!recorder.markets.contains_key(&501));
    assert!(!recorder.markets.contains_key(&502));
    assert!(recorder.markets.contains_key(&503));

    // 3. Removed market 501's Avro segment is ALREADY closed & readable, and
    //    subsequent minute image ticks / late frames write NO zombie rows to 501!
    recorder.write_due_images(start_ns + 70_000_000_000);
    recorder
        .handle_text(
            r#"{"type":"M","topic":"predictOrderbook/501","data":{"marketId":501,"updateTimestampMs":1797692175000,"bids":[[0.40,10.0]],"asks":[[0.60,10.0]]}}"#,
            start_ns + 75_000_000_000,
        )
        .unwrap();
    let ts3 = now_timestamp_ns().unwrap();
    recorder
        .handle_text(
            r#"{"type":"M","topic":"predictOrderbook/503","data":{"marketId":503,"updateTimestampMs":1797692180000,"bids":[[0.48,20.0]],"asks":[[0.52,30.0]]}}"#,
            ts3,
        )
        .unwrap();
    recorder.finish().unwrap();

    let reader = HistoricalMarketDataReader::new(Some(root.clone())).unwrap();
    let p1 = reader
        .load_packets(&inst1, start_ns as u64, (start_ns + 90_000_000_000) as u64)
        .unwrap();
    assert_eq!(
        p1.len(),
        1,
        "removed market 501 must have only its pre-removal Snapshot (no zombie minute image)"
    );
    let p3 = reader
        .load_packets(&inst3, 0, (ts3 + 60_000_000_000) as u64)
        .unwrap();
    assert_eq!(p3.len(), 1);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn incremental_hot_reload_skips_rest_for_already_tracked_resolved_market() {
    let queried_old = Arc::new(AtomicBool::new(false));
    let queried_old_srv = Arc::clone(&queried_old);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        // Expect ONLY 2 HTTP requests: /v1/markets/602 and /v1/categories/btc-updown-5m-1797692400.
        for _ in 0..2 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            if req.starts_with("GET /v1/markets/601 ") {
                queried_old_srv.store(true, Ordering::SeqCst);
                let body = r#"{"success":true,"data":{"id":601,"categorySlug":"old","conditionId":"0x1","decimalPrecision":2,"status":"RESOLVED","tradingStatus":"CLOSED","resolvedAt":"2026-12-19T16:00:00Z","outcomes":[]}}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                continue;
            }
            let body = if req.starts_with("GET /v1/markets/602 ") {
                format!(
                    r#"{{"success":true,"data":{{"id":602,"categorySlug":"btc-updown-5m-1797692400","conditionId":"0x000401cdebd4199fa15647eb4cd6bf650bba0116c3d3a9000000000000000000","decimalPrecision":2,"feeRateBps":200,"makerFeeBps":0,"isNegRisk":false,"isYieldBearing":false,"status":"REGISTERED","tradingStatus":"OPEN","resolvedAt":null,"outcomes":[{{"indexSet":1,"name":"Up","onChainId":"{SAMPLE_TOKEN_ID}","positionId":"{SAMPLE_TOKEN_ID}"}}]}}}}"#
                )
            } else if req.starts_with("GET /v1/categories/btc-updown-5m-1797692400 ") {
                r#"{"success":true,"data":{"slug":"btc-updown-5m-1797692400","protocol":"PREDICT","isNegRisk":false,"isYieldBearing":false}}"#.to_string()
            } else {
                panic!("unexpected REST request:\n{req}");
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        }
    });

    // Market 601 is ALREADY tracked (and now RESOLVED/CLOSED on REST); 602 is newly added.
    let tracked = HashSet::from([601u64]);
    let refresh = Config::load_refresh_for(
        &format!("http://{addr}"),
        "ws://127.0.0.1:1".to_string(),
        None,
        &[MarketId { market_id: 601 }, MarketId { market_id: 602 }],
        &tracked,
    )
    .await
    .expect("already-tracked resolved market 601 must not block hot-adding 602");

    assert!(
        !queried_old.load(Ordering::SeqCst),
        "REST must NOT be queried for already-tracked market 601"
    );
    assert_eq!(refresh.desired_ids, BTreeSet::from([601, 602]));
    assert_eq!(refresh.added_markets.len(), 1);
    assert_eq!(refresh.added_markets[0].market_id, 602);
    server.await.unwrap();
}
