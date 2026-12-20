use super::*;
use monte_execution::RejectReason;

#[test]
fn reject_classification_maps_every_specific_reason() {
    assert!(matches!(
        classify_submit_reject(Some(429), "too many requests"),
        RejectReason::RateLimited(_)
    ));
    assert!(matches!(
        classify_submit_reject(Some(400), "POST_ONLY order would cross the book"),
        RejectReason::PostOnlyWouldCross(_)
    ));
    assert!(matches!(
        classify_submit_reject(Some(400), "selfTradePrevention: crosses own order"),
        RejectReason::PostOnlyWouldCross(_)
    ));
    assert!(matches!(
        classify_submit_reject(Some(400), "Invalid price: not aligned to tick"),
        RejectReason::InvalidPrice(_)
    ));
    assert!(matches!(
        classify_submit_reject(Some(400), "Order below minimum value of 1 USDT"),
        RejectReason::BelowMinimumValue(_)
    ));
    assert!(matches!(
        classify_submit_reject(Some(400), "Invalid quantity below minimum size"),
        RejectReason::InvalidSize(_)
    ));
    assert!(matches!(
        classify_submit_reject(Some(422), "Insufficient collateral balance"),
        RejectReason::VenueError(_)
    ));
    assert!(matches!(
        classify_submit_reject(
            Some(400),
            "create_order_insufficient_collateral_allowance: Insufficient collateral: USDT allowance is less than the total bid amount.",
        ),
        RejectReason::VenueError(_)
    ));
    assert!(matches!(
        classify_submit_reject(
            Some(400),
            "create_order_insufficient_shares_balance: Insufficient shares: token balance is less than the total ask amount.",
        ),
        RejectReason::VenueError(_)
    ));
    assert!(matches!(
        classify_submit_reject(Some(400), "create_order_invalid_signature: bad sig"),
        RejectReason::InvalidOrder(_)
    ));
    assert!(matches!(
        classify_submit_reject(Some(500), "internal matching engine failure"),
        RejectReason::VenueError(_)
    ));
    assert_eq!(
        classify_cancel_reject(Some(400), "order already filled"),
        RejectReason::OrderAlreadyFilled
    );
    assert!(matches!(
        classify_cancel_reject(Some(404), "order not found"),
        RejectReason::OrderNotLive(_)
    ));
    assert!(matches!(
        classify_cancel_reject(Some(400), "removalLocked until speed bump expires"),
        RejectReason::VenueError(_)
    ));
}

#[test]
fn api_key_and_jwt_redact_secrets_in_debug() {
    let key = PredictApiKey::new("super-secret-api-key".to_owned()).unwrap();
    assert!(!format!("{key:?}").contains("super-secret"));
    let jwt = PredictJwt::new(
        "eyJhbGciOiJIUzI1NiJ9.secret.sig".to_owned(),
        DEFAULT_JWT_TTL,
        DEFAULT_JWT_RENEW_AFTER,
    );
    assert!(!format!("{jwt:?}").contains("eyJhbGci"));
    assert!(!format!("{jwt:?}").contains("secret"));
}

#[test]
fn parses_official_predict_v2_wire_schemas() {
    let err_json = r#"{"success":false,"code":400,"error":"create_order_price_precision_too_high","message":"Too many decimals","timestamp":"2026-12-20T00:00:00Z"}"#;
    let detail = extract_error_detail(err_json);
    assert!(detail.contains("create_order_price_precision_too_high"));
    assert!(matches!(
        classify_submit_reject(Some(400), &detail),
        RejectReason::InvalidPrice(_)
    ));
    assert!(matches!(
        classify_submit_reject(Some(400), "create_order_min_order_value_not_met: < 1 USDT"),
        RejectReason::BelowMinimumValue(_)
    ));
    assert!(matches!(
        classify_submit_reject(Some(400), "create_order_min_order_size_not_met: < 1 share"),
        RejectReason::InvalidSize(_)
    ));

    let co_json = r#"{"success":true,"data":{"orderId":"98765","orderHash":"0xabcd","removalLockedUntil":"2026-12-20T00:00:05Z"}}"#;
    let co: CreateOrderResponse = serde_json::from_str(co_json).unwrap();
    assert_eq!(co.resolved_order_id(), Some("98765"));
    assert_eq!(co.resolved_order_hash(), Some("0xabcd"));

    let ord_json = r#"{"id":"98765","hash":"0xabcd","marketId":5330286,"status":"OPEN","amount":"5000000000000000000","amountFilled":"0"}"#;
    let ord: RestOrder = serde_json::from_str(ord_json).unwrap();
    assert_eq!(ord.resolved_hash(), Some("0xabcd"));
    assert_eq!(ord.amount_filled_wei(), Some(0));

    let act_json = r#"{"name":"MATCH_SUCCESS","createdAt":"2026-12-20T00:00:01Z","transactionHash":"0xtx1","marketId":5330286,"orderId":"98765","orderHash":"0xabcd","amount":"5000000000000000000","price":"420000000000000000","collateralAmount":"2100000000000000000","fee":"10000000000000000"}"#;
    let act: RestActivity = serde_json::from_str(act_json).unwrap();
    assert!(act.is_match_success());
    assert_eq!(act.resolved_shares_wei(), Some("5000000000000000000"));
    assert_eq!(act.resolved_price_wei(), Some("420000000000000000"));
    assert_eq!(act.resolved_fee_wei(), Some("10000000000000000"));
    assert_eq!(act.resolved_fee_type(), None);

    let rem_json = r#"{"success":true,"removed":[101,"102"],"noop":[],"rejected":[],"pending":[]}"#;
    let rem: RemoveOrdersResponse = serde_json::from_str(rem_json).unwrap();
    assert_eq!(rem.removed, vec!["101".to_owned(), "102".to_owned()]);
}

use super::super::signing::{
    PredictNetwork, PredictOrderSide, PredictSigner, PredictTimeInForce, PredictWalletType,
    SelfTradePrevention, UnsignedPredictOrder, ZERO_BUILDER, encode_hex_prefixed,
    parse_u256_decimal,
};
use std::sync::{Arc, Mutex as StdMutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const TEST_PK: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";

async fn spawn_scripted_http<F>(handler: F) -> String
where
    F: Fn(&str, &str, &str) -> (u16, String, Vec<(String, String)>) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 2048];
                let header_end = loop {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                    let Ok(n) = stream.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                };
                let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let first = head.lines().next().unwrap_or("");
                let mut parts = first.split_ascii_whitespace();
                let method = parts.next().unwrap_or("").to_owned();
                let path = parts.next().unwrap_or("").to_owned();
                let content_len: usize = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                while buf.len() < header_end + content_len {
                    let Ok(n) = stream.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }
                let (status, body, extra_headers) = handler(&method, &path, &head);
                let mut resp = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                    body.len()
                );
                for (k, v) in extra_headers {
                    resp.push_str(&format!("{k}: {v}\r\n"));
                }
                resp.push_str("\r\n");
                resp.push_str(&body);
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.flush().await;
            });
        }
    });
    format!("http://{addr}")
}

fn make_rest_client(base_url: String) -> PredictRestClient {
    let signer =
        PredictSigner::new(TEST_PK, PredictNetwork::Mainnet, PredictWalletType::Eoa, None).unwrap();
    let api_key = PredictApiKey::new("test-rest-secret-key".to_owned()).unwrap();
    PredictRestClient::new(base_url, PredictNetwork::Mainnet, Some(api_key), signer).unwrap()
}

fn sample_create_order_body(client: &PredictRestClient) -> CreateOrderBody {
    let unsigned = UnsignedPredictOrder {
        salt: 42,
        maker: client.signer().maker_address(),
        position_id: parse_u256_decimal("1000000000000000000").unwrap(),
        maker_amount: 2_000_000_000_000_000_000,
        taker_amount: 4_000_000_000_000_000_000,
        side: PredictOrderSide::Buy,
        expiration: 1_900_000_000,
        builder: ZERO_BUILDER,
    };
    let signed = client
        .signer()
        .sign_order(
            &unsigned,
            "1000000000000000000",
            &encode_hex_prefixed(&ZERO_BUILDER),
        )
        .unwrap();
    PredictSigner::build_create_order_body(
        signed.wire,
        500_000_000_000_000_000,
        PredictTimeInForce::Gtd,
        true,
        SelfTradePrevention::CancelMaker,
    )
}

#[tokio::test]
async fn http_200_envelope_success_false_errors_across_all_endpoints() {
    let auth_fail_mode = Arc::new(StdMutex::new(0u8));
    let mode_cl = Arc::clone(&auth_fail_mode);
    let url = spawn_scripted_http(move |method, path, _head| {
        let mode = *mode_cl.lock().unwrap();
        if path == "/v1/auth/message" {
            if mode == 1 {
                return (
                    200,
                    r#"{"success":false,"error":"auth_msg_err","message":"denied"}"#.to_owned(),
                    vec![],
                );
            }
            return (
                200,
                r#"{"success":true,"data":{"message":"nonce-1"}}"#.to_owned(),
                vec![],
            );
        }
        if path == "/v1/auth" {
            if mode == 2 {
                return (
                    200,
                    r#"{"success":false,"error":"auth_token_err","message":"bad sig"}"#.to_owned(),
                    vec![],
                );
            }
            return (
                200,
                r#"{"success":true,"data":{"token":"tok-1"}}"#.to_owned(),
                vec![],
            );
        }
        if method == "GET" && path == "/v2/orders/0xmissing" {
            return (404, r#"{"success":false,"error":"not_found"}"#.to_owned(), vec![]);
        }
        if method == "GET" && path == "/v2/orders/0xnull" {
            return (200, r#"{"success":true,"data":null}"#.to_owned(), vec![]);
        }
        if method == "POST" && path == "/v2/orders" && mode == 3 {
            return (200, r#"{"success":true,"data":null}"#.to_owned(), vec![]);
        }
        if method == "POST" && path == "/v2/orders" && mode == 4 {
            return (200, "{}".to_owned(), vec![]);
        }
        (
            200,
            r#"{"success":false,"error":"create_order_min_order_value_not_met","message":"rejected"}"#
                .to_owned(),
            vec![],
        )
    })
    .await;

    let client = make_rest_client(url);
    *auth_fail_mode.lock().unwrap() = 1;
    assert!(client.authenticate().await.is_err());

    *auth_fail_mode.lock().unwrap() = 2;
    assert!(client.authenticate().await.is_err());

    *auth_fail_mode.lock().unwrap() = 0;
    client.authenticate().await.unwrap();

    // POST /v2/orders HTTP 200 success:false -> Err with definitive_reject == true.
    let body = sample_create_order_body(&client);
    let create_err = client.create_order(&body).await.unwrap_err();
    assert!(create_err.is_definitive_submit_reject());

    // POST /v2/orders HTTP 200 {"success":true,"data":null} or {} -> Err (never silently Accepted).
    *auth_fail_mode.lock().unwrap() = 3;
    let null_err = client.create_order(&body).await.unwrap_err();
    assert!(!null_err.is_definitive_submit_reject());
    *auth_fail_mode.lock().unwrap() = 4;
    let empty_err = client.create_order(&body).await.unwrap_err();
    assert!(!empty_err.is_definitive_submit_reject());
    *auth_fail_mode.lock().unwrap() = 0;

    // POST /v2/orders/remove & /remove-by-hash HTTP 200 success:false -> Err.
    assert!(client.remove_orders_by_id(&["1".to_owned()]).await.is_err());
    assert!(client.remove_orders_by_hash(&["0x1".to_owned()]).await.is_err());

    // GET /v2/orders, /v2/account/activity, /v1/positions HTTP 200 success:false -> Err.
    assert!(client.get_open_orders(Some(1)).await.is_err());
    assert!(client.get_match_activity(Some(1)).await.is_err());
    assert!(client.get_position_shares(1, "100").await.is_err());

    // GET /v2/orders/{hash}: HTTP 200 success:false and data:null -> Err; ONLY HTTP 404 -> Ok(None).
    assert!(client.get_order_by_hash("0xfail").await.is_err());
    assert!(client.get_order_by_hash("0xnull").await.is_err());
    assert!(client.get_order_by_hash("0xmissing").await.unwrap().is_none());
}

#[tokio::test]
async fn consecutive_401_does_not_retry_storm_and_3xx_does_not_leak_secrets() {
    let trap_hits = Arc::new(StdMutex::new(0usize));
    let trap_hits_cl = Arc::clone(&trap_hits);
    let trap_url = spawn_scripted_http(move |_m, _p, _h| {
        *trap_hits_cl.lock().unwrap() += 1;
        (200, "{}".to_owned(), vec![])
    })
    .await;

    let counts = Arc::new(StdMutex::new((0usize, 0usize)));
    let counts_cl = Arc::clone(&counts);
    let trap_dest = format!("{trap_url}/steal");
    let url = spawn_scripted_http(move |_method, path, _head| {
        if path == "/v1/auth/message" {
            return (
                200,
                r#"{"success":true,"data":{"message":"nonce"}}"#.to_owned(),
                vec![],
            );
        }
        if path == "/v1/auth" {
            let mut g = counts_cl.lock().unwrap();
            g.0 += 1;
            return (
                200,
                format!(r#"{{"success":true,"data":{{"token":"jwt-{}"}}}}"#, g.0),
                vec![],
            );
        }
        if path.starts_with("/v2/orders/0xredir") {
            return (
                302,
                String::new(),
                vec![("Location".to_owned(), trap_dest.clone())],
            );
        }
        let mut g = counts_cl.lock().unwrap();
        g.1 += 1;
        (
            401,
            r#"{"success":false,"error":"unauthorized","message":"always 401"}"#.to_owned(),
            vec![],
        )
    })
    .await;

    let client = make_rest_client(url);
    client.authenticate().await.unwrap();
    let err = client.get_open_orders(Some(1)).await.unwrap_err();
    assert_eq!(err.status, Some(401));
    // Exactly 1 initial auth + 1 reactive re-auth, and 2 GET attempts total (zero retry storm).
    let (auth_calls, get_calls) = *counts.lock().unwrap();
    assert_eq!(auth_calls, 2);
    assert_eq!(get_calls, 2);

    // 3xx redirect must NOT follow Location and must NEVER leak x-api-key or Bearer JWT.
    let redir_err = client.get_order_by_hash("0xredir").await.unwrap_err();
    assert_eq!(redir_err.status, Some(302));
    assert_eq!(*trap_hits.lock().unwrap(), 0);
}

#[tokio::test]
async fn concurrent_401_shares_single_reauth_under_auth_lock() {
    let auth_calls = Arc::new(StdMutex::new(0usize));
    let auth_cl = Arc::clone(&auth_calls);
    let url = spawn_scripted_http(move |_method, path, head| {
        if path == "/v1/auth/message" {
            return (
                200,
                r#"{"success":true,"data":{"message":"nonce"}}"#.to_owned(),
                vec![],
            );
        }
        if path == "/v1/auth" {
            let mut n = auth_cl.lock().unwrap();
            *n += 1;
            let jwt_gen = *n;
            return (
                200,
                format!(r#"{{"success":true,"data":{{"token":"jwt-{jwt_gen}"}}}}"#),
                vec![],
            );
        }
        // Reject jwt-1 with 401, accept jwt-2.
        if head.to_ascii_lowercase().contains("authorization: bearer jwt-2") {
            return (200, r#"{"success":true,"data":[]}"#.to_owned(), vec![]);
        }
        (
            401,
            r#"{"success":false,"error":"unauthorized","message":"expired"}"#.to_owned(),
            vec![],
        )
    })
    .await;

    let client = make_rest_client(url);
    client.authenticate().await.unwrap();
    assert_eq!(client.jwt_generation(), 1);

    let (r1, r2, r3, r4) = tokio::join!(
        client.get_open_orders(Some(1)),
        client.get_open_orders(Some(1)),
        client.get_open_orders(Some(1)),
        client.get_open_orders(Some(1)),
    );
    assert!(r1.is_ok() && r2.is_ok() && r3.is_ok() && r4.is_ok());
    assert_eq!(client.jwt_generation(), 2);
    // 1 initial auth + exactly 1 shared refresh across all 4 concurrent 401 callers.
    assert_eq!(*auth_calls.lock().unwrap(), 2);
}

#[tokio::test]
async fn pagination_cursor_early_stop_and_max_pages_guard() {
    let activity_pages = Arc::new(StdMutex::new(0usize));
    let act_cl = Arc::clone(&activity_pages);
    let url = spawn_scripted_http(move |_method, path, _head| {
        if path == "/v1/auth/message" {
            return (
                200,
                r#"{"success":true,"data":{"message":"nonce"}}"#.to_owned(),
                vec![],
            );
        }
        if path == "/v1/auth" {
            return (
                200,
                r#"{"success":true,"data":{"token":"jwt-pg"}}"#.to_owned(),
                vec![],
            );
        }
        if path.starts_with("/v2/orders?status=OPEN&marketId=1") {
            if !path.contains("after=") {
                return (
                    200,
                    r#"{"success":true,"cursor":"c2","data":[{"id":"1","marketId":1,"hash":"0x1","status":"OPEN"}]}"#
                        .to_owned(),
                    vec![],
                );
            }
            return (
                200,
                r#"{"success":true,"data":[{"id":"2","marketId":1,"hash":"0x2","status":"OPEN"}]}"#
                    .to_owned(),
                vec![],
            );
        }
        if path.starts_with("/v2/orders?status=OPEN&marketId=999") {
            let page_num: usize = path
                .split("after=p")
                .nth(1)
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let next = page_num + 1;
            return (
                200,
                format!(
                    r#"{{"success":true,"cursor":"p{next}","data":[{{"id":"{next}","marketId":999,"hash":"0x{next}","status":"OPEN"}}]}}"#
                ),
                vec![],
            );
        }
        if path.starts_with("/v2/account/activity") {
            if let Some(after_idx) = path.find("occurredAfter=") {
                let rest_q = &path[after_idx + "occurredAfter=".len()..];
                let val = rest_q.split('&').next().unwrap_or("");
                assert!(
                    val.len() >= 13 && val.bytes().all(|b| b.is_ascii_digit()),
                    "occurredAfter must be a Unix ms integer, got: {val}"
                );
            }
            *act_cl.lock().unwrap() += 1;
            return (
                200,
                r#"{"success":true,"cursor":"page2-never-fetched","data":[{"name":"MATCH_SUCCESS","createdAt":"2026-12-20T12:00:00Z","transactionHash":"0xnew","marketId":1,"orderHash":"0xh1","amount":"1000000000000000000","price":"500000000000000000"},{"name":"MATCH_SUCCESS","createdAt":"2026-12-20T11:00:00Z","transactionHash":"0xold","marketId":1,"orderHash":"0xh0","amount":"1000000000000000000","price":"500000000000000000"}]}"#
                    .to_owned(),
                vec![],
            );
        }
        (404, "{}".to_owned(), vec![])
    })
    .await;

    let client = make_rest_client(url);
    // Multi-page cursor returns rows from both page 1 and page 2.
    let orders = client.get_open_orders(Some(1)).await.unwrap();
    assert_eq!(orders.len(), 2);

    // Infinite distinct cursors hit MAX_PAGES and return Err instead of looping forever.
    let err = client.get_open_orders(Some(999)).await.unwrap_err();
    assert!(err.message.contains("pagination limit"), "{err}");

    // Early-stop on occurredAfter cutoff stops after page 1 without fetching page 2.
    let cutoff = parse_rfc3339_to_ns("2026-12-20T11:30:00Z").unwrap();
    let rows = client
        .get_match_activity_since(Some(1), Some(cutoff), None)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].transaction_hash.as_deref(), Some("0xnew"));
    assert_eq!(*activity_pages.lock().unwrap(), 1);

    // Early-stop on stop_keys stops after page 1 without fetching page 2.
    let mut stop_keys = HashSet::new();
    stop_keys.insert("tx:0xh0:0xold".to_owned());
    let rows2 = client
        .get_match_activity_since(Some(1), None, Some(&stop_keys))
        .await
        .unwrap();
    assert_eq!(rows2.len(), 1);
    assert_eq!(*activity_pages.lock().unwrap(), 2);
}
