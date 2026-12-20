use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const SAMPLE_TOKEN_UP: &str =
    "1812439457323149536895055853825982279216706053729150459362176992161558429696";
const SAMPLE_TOKEN_DOWN: &str =
    "1812439457323149536895055853825982279216706053729150459362176992161558429697";
const SAMPLE_CONDITION: &str =
    "0x000401cdebd4199fa15647eb4cd6bf650bba0116c3d3a9000000000000000000";

const SAMPLE_MARKET_JSON: &str = r#"{
    "id": 5418966,
    "categorySlug": "eth-updown-1h-1797692400",
    "conditionId": "0x000401cdebd4199fa15647eb4cd6bf650bba0116c3d3a9000000000000000000",
    "decimalPrecision": 2,
    "feeRateBps": 200,
    "makerFeeBps": 0,
    "isNegRisk": false,
    "isYieldBearing": false,
    "status": "REGISTERED",
    "tradingStatus": "OPEN",
    "resolvedAt": null,
    "outcomes": [
        {
            "indexSet": 1,
            "name": "Up",
            "onChainId": "1812439457323149536895055853825982279216706053729150459362176992161558429696",
            "positionId": "1812439457323149536895055853825982279216706053729150459362176992161558429696"
        },
        {
            "indexSet": 2,
            "name": "Down",
            "onChainId": "1812439457323149536895055853825982279216706053729150459362176992161558429697",
            "positionId": "1812439457323149536895055853825982279216706053729150459362176992161558429697"
        }
    ]
}"#;

const SAMPLE_PREDICT_CATEGORY_JSON: &str = r#"{
    "slug": "eth-updown-1h-1797692400",
    "protocol": "PREDICT",
    "isNegRisk": false,
    "isYieldBearing": false
}"#;

const SAMPLE_LEGACY_CATEGORY_JSON: &str = r#"{
    "slug": "eth-updown-1h-1797692400",
    "protocol": "LEGACY",
    "isNegRisk": false,
    "isYieldBearing": false
}"#;

#[test]
fn instrument_id_pins_naming_rule_and_never_ends_in_p() {
    let id = instrument_id("eth-updown-1h-1797692400", "Up", SAMPLE_TOKEN_UP).unwrap();
    let hash = token_id_hash8(SAMPLE_TOKEN_UP);
    assert_eq!(hash.len(), 8);
    assert!(hash
        .bytes()
        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_lowercase()));
    assert_eq!(id, format!("PREDICT.ETH-UPDOWN-1H-1797692400_UP_{hash}"));
    assert!(!monte_core::is_perp_instrument(&id));
    assert!(!monte_core::is_perp_symbol(
        id.strip_prefix("PREDICT.").unwrap()
    ));

    // Long slug truncates cleanly to <= 32 chars and collapses separators.
    let long = instrument_id(
        "---will-btc-reach-250k-before-end-of-december-2026---",
        "Yes / Win",
        SAMPLE_TOKEN_DOWN,
    )
    .unwrap();
    let symbol = long.strip_prefix("PREDICT.").unwrap();
    let parts: Vec<&str> = symbol.split('_').collect();
    assert_eq!(parts.len(), 3);
    assert!(parts[0].len() <= 32);
    assert!(!parts[0].ends_with('-'));
}

#[test]
fn resolves_predict_protocol_market_definition() {
    let market: ApiMarket = serde_json::from_str(SAMPLE_MARKET_JSON).unwrap();
    let category: ApiCategory = serde_json::from_str(SAMPLE_PREDICT_CATEGORY_JSON).unwrap();
    let defs = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &BTreeMap::from([(5418966, market)]),
        &BTreeMap::from([("eth-updown-1h-1797692400".to_string(), category)]),
    )
    .unwrap();
    assert_eq!(defs.len(), 1);
    let def = &defs[0];
    assert_eq!(def.schema_version, DEFINITION_SCHEMA_VERSION);
    assert_eq!(def.market_id, 5418966);
    assert_eq!(def.token_id, SAMPLE_TOKEN_UP);
    assert_eq!(def.condition_id, SAMPLE_CONDITION);
    assert_eq!(def.category_slug, "eth-updown-1h-1797692400");
    assert_eq!(def.protocol, "PREDICT");
    assert_eq!(def.kind, "prediction");
    assert_eq!(def.outcome, "Up");
    assert_eq!(def.quote, "USDT");
    assert_eq!(def.decimal_precision, 2);
    assert_eq!(def.tick_size, "0.01");
    assert_eq!(def.fee_rate_bps, 200);
    assert_eq!(def.maker_fee_bps, 0);
    assert!(!def.neg_risk);
    assert!(!def.yield_bearing);
    assert!(def
        .instrument
        .starts_with("PREDICT.ETH-UPDOWN-1H-1797692400_UP_"));
}

#[test]
fn rejects_legacy_missing_and_unknown_protocols() {
    let market: ApiMarket = serde_json::from_str(SAMPLE_MARKET_JSON).unwrap();
    let markets = BTreeMap::from([(5418966, market)]);

    let legacy: ApiCategory = serde_json::from_str(SAMPLE_LEGACY_CATEGORY_JSON).unwrap();
    let err = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &markets,
        &BTreeMap::from([("eth-updown-1h-1797692400".to_string(), legacy)]),
    )
    .unwrap_err();
    assert!(err.contains("LEGACY"), "expected LEGACY in error: {err}");
    assert!(err.contains("PREDICT"), "expected PREDICT in error: {err}");

    let missing = ApiCategory {
        slug: "eth-updown-1h-1797692400".to_string(),
        protocol: None,
        is_neg_risk: Some(false),
        is_yield_bearing: Some(false),
    };
    let err = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &markets,
        &BTreeMap::from([("eth-updown-1h-1797692400".to_string(), missing)]),
    )
    .unwrap_err();
    assert!(err.contains("missing required protocol"), "{err}");

    let unknown = ApiCategory {
        slug: "eth-updown-1h-1797692400".to_string(),
        protocol: Some("V3_EXPERIMENTAL".to_string()),
        is_neg_risk: Some(false),
        is_yield_bearing: Some(false),
    };
    let err = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &markets,
        &BTreeMap::from([("eth-updown-1h-1797692400".to_string(), unknown)]),
    )
    .unwrap_err();
    assert!(err.contains("V3_EXPERIMENTAL"), "{err}");
}

#[test]
fn rejects_invalid_markets_and_duplicates() {
    let base_market: ApiMarket = serde_json::from_str(SAMPLE_MARKET_JSON).unwrap();
    let category: ApiCategory = serde_json::from_str(SAMPLE_PREDICT_CATEGORY_JSON).unwrap();
    let cats = BTreeMap::from([("eth-updown-1h-1797692400".to_string(), category)]);

    let err = resolve_markets(&[MarketId { market_id: 0 }], &BTreeMap::new(), &cats).unwrap_err();
    assert!(err.contains("positive integer"), "{err}");

    let mut resolved = base_market.clone();
    resolved.resolved_at = Some("2026-12-19T16:00:00Z".to_string());
    let err = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &BTreeMap::from([(5418966, resolved)]),
        &cats,
    )
    .unwrap_err();
    assert!(err.contains("resolved"), "{err}");

    let mut closed = base_market.clone();
    closed.trading_status = Some("CLOSED".to_string());
    let err = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &BTreeMap::from([(5418966, closed)]),
        &cats,
    )
    .unwrap_err();
    assert!(err.contains("closed"), "{err}");

    let err = resolve_markets(
        &[
            MarketId { market_id: 5418966 },
            MarketId { market_id: 5418966 },
        ],
        &BTreeMap::from([(5418966, base_market)]),
        &cats,
    )
    .unwrap_err();
    assert!(err.contains("would both be"), "{err}");
}

#[test]
fn resolve_markets_strict_edge_cases() {
    let base_market: ApiMarket = serde_json::from_str(SAMPLE_MARKET_JSON).unwrap();
    let base_cat: ApiCategory = serde_json::from_str(SAMPLE_PREDICT_CATEGORY_JSON).unwrap();
    let cats = BTreeMap::from([("eth-updown-1h-1797692400".to_string(), base_cat.clone())]);

    // 1. market_id > i64::MAX must fail.
    let too_big = (i64::MAX as u64) + 1;
    let err = resolve_markets(&[MarketId { market_id: too_big }], &BTreeMap::new(), &cats)
        .unwrap_err();
    assert!(err.contains("i64::MAX"), "{err}");

    // 2. market.id mismatch must fail.
    let mut wrong_id = base_market.clone();
    wrong_id.id = 999999;
    let err = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &BTreeMap::from([(5418966, wrong_id)]),
        &cats,
    )
    .unwrap_err();
    assert!(err.contains("mismatched market id"), "{err}");

    // 3. category.slug mismatch must fail.
    let mut wrong_cat = base_cat.clone();
    wrong_cat.slug = "other-slug".to_string();
    let err = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &BTreeMap::from([(5418966, base_market.clone())]),
        &BTreeMap::from([("eth-updown-1h-1797692400".to_string(), wrong_cat)]),
    )
    .unwrap_err();
    assert!(err.contains("mismatched slug"), "{err}");

    // 4. %2f, control chars, dots, slashes, non-ASCII in categorySlug must fail.
    for bad_slug in [
        "",
        ".",
        "..",
        "a%2fb",
        "a/b",
        "a\\b",
        "a?b",
        "a#b",
        "a b",
        "a\x00b",
        "a\rb",
        "a.b",
        "café",
    ] {
        assert!(!is_valid_category_slug(bad_slug), "slug {bad_slug:?} should fail");
        let mut m = base_market.clone();
        m.category_slug = bad_slug.to_string();
        let err = resolve_markets(
            &[MarketId { market_id: 5418966 }],
            &BTreeMap::from([(5418966, m)]),
            &cats,
        )
        .unwrap_err();
        assert!(err.contains("invalid categorySlug"), "{bad_slug:?}: {err}");
    }

    // 5. resolvedAt: Some("") and Some("  ") are NOT treated as resolved.
    for blank in ["", "   "] {
        let mut m = base_market.clone();
        m.resolved_at = Some(blank.to_string());
        let defs = resolve_markets(
            &[MarketId { market_id: 5418966 }],
            &BTreeMap::from([(5418966, m)]),
            &cats,
        )
        .unwrap();
        assert_eq!(defs.len(), 1);
    }

    // 6. Duplicate indexSet == 1 must fail.
    let mut dup_primary = base_market.clone();
    dup_primary.outcomes.push(ApiOutcome {
        index_set: 1,
        name: "Up2".to_string(),
        on_chain_id: Some(SAMPLE_TOKEN_DOWN.to_string()),
        position_id: Some(SAMPLE_TOKEN_DOWN.to_string()),
    });
    let err = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &BTreeMap::from([(5418966, dup_primary)]),
        &cats,
    )
    .unwrap_err();
    assert!(err.contains("duplicate primary outcomes"), "{err}");

    // 7. Missing or blank positionId must fail even when onChainId is present.
    let mut missing_pos = base_market.clone();
    missing_pos.outcomes[0].position_id = None;
    let err = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &BTreeMap::from([(5418966, missing_pos)]),
        &cats,
    )
    .unwrap_err();
    assert!(err.contains("positionId"), "{err}");

    let mut blank_pos = base_market.clone();
    blank_pos.outcomes[0].position_id = Some("   ".to_string());
    let err = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &BTreeMap::from([(5418966, blank_pos)]),
        &cats,
    )
    .unwrap_err();
    assert!(err.contains("positionId"), "{err}");

    // 8. Out-of-range decimalPrecision (0 and 7) must fail.
    for prec in [0, 7] {
        let mut m = base_market.clone();
        m.decimal_precision = prec;
        let err = resolve_markets(
            &[MarketId { market_id: 5418966 }],
            &BTreeMap::from([(5418966, m)]),
            &cats,
        )
        .unwrap_err();
        assert!(err.contains("decimalPrecision"), "{prec}: {err}");
    }

    // 9. Category vs market isNegRisk / isYieldBearing conflict must fail.
    let mut nr_conflict = base_market.clone();
    nr_conflict.is_neg_risk = Some(true);
    let err = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &BTreeMap::from([(5418966, nr_conflict)]),
        &cats,
    )
    .unwrap_err();
    assert!(err.contains("conflicting isNegRisk"), "{err}");

    let mut yb_conflict = base_market.clone();
    yb_conflict.is_yield_bearing = Some(true);
    let err = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &BTreeMap::from([(5418966, yb_conflict)]),
        &cats,
    )
    .unwrap_err();
    assert!(err.contains("conflicting isYieldBearing"), "{err}");
}

#[tokio::test]
async fn fetch_definitions_queries_market_and_category_with_api_key() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            assert!(
                req.to_ascii_lowercase()
                    .contains("x-api-key: test-secret-key"),
                "missing x-api-key header in:\n{req}"
            );
            let body = if req.starts_with("GET /v1/markets/5418966 ") {
                format!(r#"{{"success":true,"data":{SAMPLE_MARKET_JSON}}}"#)
            } else if req.starts_with("GET /v1/categories/eth-updown-1h-1797692400 ") {
                format!(r#"{{"success":true,"data":{SAMPLE_PREDICT_CATEGORY_JSON}}}"#)
            } else {
                panic!("unexpected request:\n{req}");
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        }
    });

    let client = rest_client().unwrap();
    let defs = fetch_definitions(
        &client,
        &format!("http://{addr}"),
        Some("test-secret-key"),
        &[MarketId { market_id: 5418966 }],
    )
    .await
    .unwrap();
    assert_eq!(defs.len(), 1);
    assert_eq!(defs[0].protocol, "PREDICT");
    assert_eq!(defs[0].market_id, 5418966);
    server.await.unwrap();
}

async fn serve_single_http_response(status_line: &'static str, body: String) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener.accept().await {
            let mut buf = vec![0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let resp = format!(
                "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn fetch_definitions_error_branches_and_no_redirect_leak() {
    let client = rest_client().unwrap();

    // 1. Empty request list returns Ok([]) without touching network.
    let empty = fetch_definitions(&client, "http://127.0.0.1:1", None, &[])
        .await
        .unwrap();
    assert!(empty.is_empty());

    // 2. market_id > i64::MAX rejected before network.
    let err = fetch_definitions(
        &client,
        "http://127.0.0.1:1",
        None,
        &[MarketId {
            market_id: (i64::MAX as u64) + 1,
        }],
    )
    .await
    .unwrap_err();
    assert!(err.contains("i64::MAX"), "{err}");

    // 3. HTTP 4xx and 5xx truncate huge error bodies.
    let huge_err = "E".repeat(2048);
    let url_404 = serve_single_http_response("404 Not Found", huge_err.clone()).await;
    let err = fetch_definitions(&client, &url_404, None, &[MarketId { market_id: 1 }])
        .await
        .unwrap_err();
    assert!(err.contains("404"), "{err}");
    assert!(err.contains("... (truncated)"), "{err}");
    assert!(err.len() < 1024, "error message must be truncated: len={}", err.len());

    let url_502 = serve_single_http_response("502 Bad Gateway", "upstream error".into()).await;
    let err = fetch_definitions(&client, &url_502, None, &[MarketId { market_id: 1 }])
        .await
        .unwrap_err();
    assert!(err.contains("502"), "{err}");

    // 4. HTTP 302 redirect must NOT be followed and must NOT leak x-api-key.
    let evil_hit = Arc::new(AtomicBool::new(false));
    let evil_hit_srv = Arc::clone(&evil_hit);
    let evil_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let evil_addr = evil_listener.local_addr().unwrap();
    let evil_task = tokio::spawn(async move {
        if let Ok((mut sock, _)) = evil_listener.accept().await {
            evil_hit_srv.store(true, Ordering::SeqCst);
            let mut buf = vec![0u8; 1024];
            let _ = sock.read(&mut buf).await;
        }
    });

    let redir_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let redir_addr = redir_listener.local_addr().unwrap();
    let redir_task = tokio::spawn(async move {
        let (mut sock, _) = redir_listener.accept().await.unwrap();
        let mut buf = vec![0u8; 2048];
        let _ = sock.read(&mut buf).await.unwrap();
        let resp = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://{evil_addr}/steal\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        sock.write_all(resp.as_bytes()).await.unwrap();
    });

    let err = fetch_definitions(
        &client,
        &format!("http://{redir_addr}"),
        Some("super-secret-api-key"),
        &[MarketId { market_id: 1 }],
    )
    .await
    .unwrap_err();
    assert!(err.contains("302"), "{err}");
    redir_task.await.unwrap();
    assert!(
        !evil_hit.load(Ordering::SeqCst),
        "redirect target must NEVER be contacted"
    );
    evil_task.abort();

    // 5. success: false envelope.
    let url_false = serve_single_http_response(
        "200 OK",
        r#"{"success":false,"message":"rate limited"}"#.into(),
    )
    .await;
    let err = fetch_definitions(&client, &url_false, None, &[MarketId { market_id: 1 }])
        .await
        .unwrap_err();
    assert!(err.contains("rate limited"), "{err}");

    // 6. Missing data field.
    let url_no_data = serve_single_http_response("200 OK", r#"{"success":true}"#.into()).await;
    let err = fetch_definitions(&client, &url_no_data, None, &[MarketId { market_id: 1 }])
        .await
        .unwrap_err();
    assert!(err.contains("missing data field"), "{err}");

    // 7. Malformed JSON.
    let url_bad_json = serve_single_http_response("200 OK", "not-json{".into()).await;
    let err = fetch_definitions(&client, &url_bad_json, None, &[MarketId { market_id: 1 }])
        .await
        .unwrap_err();
    assert!(err.contains("bad Predict response"), "{err}");

    // 8. End-to-end HTTP LEGACY protocol rejection.
    let leg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leg_addr = leg_listener.local_addr().unwrap();
    let leg_srv = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut sock, _) = leg_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            let body = if req.starts_with("GET /v1/markets/5418966 ") {
                format!(r#"{{"success":true,"data":{SAMPLE_MARKET_JSON}}}"#)
            } else {
                format!(r#"{{"success":true,"data":{SAMPLE_LEGACY_CATEGORY_JSON}}}"#)
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        }
    });
    let err = fetch_definitions(
        &client,
        &format!("http://{leg_addr}"),
        None,
        &[MarketId { market_id: 5418966 }],
    )
    .await
    .unwrap_err();
    assert!(err.contains("LEGACY"), "{err}");
    leg_srv.await.unwrap();
}

#[test]
fn handles_nullable_rest_fields_and_prefers_position_id() {
    let json = r#"{
        "id": 5418966,
        "categorySlug": "eth-updown-1h-1797692400",
        "conditionId": "0x000401cdebd4199fa15647eb4cd6bf650bba0116c3d3a9000000000000000000",
        "decimalPrecision": 2,
        "feeRateBps": null,
        "makerFeeBps": null,
        "isNegRisk": null,
        "isYieldBearing": null,
        "outcomes": [
            {
                "indexSet": 1,
                "name": "Up",
                "onChainId": "11111111111111111111111111111111111111111111111111",
                "positionId": "22222222222222222222222222222222222222222222222222"
            }
        ]
    }"#;
    let market: ApiMarket = serde_json::from_str(json).unwrap();
    let category: ApiCategory = serde_json::from_str(SAMPLE_PREDICT_CATEGORY_JSON).unwrap();
    let defs = resolve_markets(
        &[MarketId { market_id: 5418966 }],
        &BTreeMap::from([(5418966, market)]),
        &BTreeMap::from([("eth-updown-1h-1797692400".to_string(), category)]),
    )
    .unwrap();
    assert_eq!(defs[0].fee_rate_bps, 0);
    assert_eq!(defs[0].maker_fee_bps, 0);
    assert_eq!(
        defs[0].token_id,
        "22222222222222222222222222222222222222222222222222"
    );
}
