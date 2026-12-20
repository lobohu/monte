//! Full-lifecycle order-entry integration tests for Predict.fun (`PREDICT` V2)
//! running against an in-process fake HTTP + RFC 7692 `permessage-deflate` WS
//! server.

mod edge_cases;
mod harness;

use crate::live_session::RecoveryLimits;
use crate::predict::live::{
    PredictBalanceParams, connect_predict_live_venue_with_limits, read_predict_wallet_balances,
};
use crate::predict::rest::PredictApiKey;
use crate::predict::signing::{PredictNetwork, PredictWalletType};
use harness::{
    FakeActivityRecord, FakeOrderRecord, FakePredictServer, FakePredictState, TEST_API_KEY,
    TEST_MARKET_ID, TEST_POSITION_ID, TEST_PRIVATE_KEY, cancel_req, submit_req, wait_for_events,
    wait_for_ws_connections,
};
use monte_core::{OrderType, Side};
use monte_execution::{ExecutionVenue, FillLiquidity, OrderEvent, RejectReason};
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

fn fast_limits() -> RecoveryLimits {
    RecoveryLimits {
        poll: Duration::from_millis(20),
        settle: Duration::from_millis(600),
        reconnect: Duration::from_secs(3),
    }
}

#[test]
fn startup_cancels_own_orders_and_refuses_foreign_market_or_legacy_protocol() {
    // 1. LEGACY protocol must be refused at startup.
    let mut legacy_state = FakePredictState::default();
    legacy_state.protocol = "LEGACY".to_owned();
    let legacy_server = FakePredictServer::start(legacy_state);
    let err = connect_predict_live_venue_with_limits(legacy_server.config(), fast_limits())
        .err()
        .expect("LEGACY protocol must fail startup");
    assert!(err.to_string().contains("LEGACY"), "{err}");

    // 2. Tick mismatch must be refused at startup.
    let tick_server = FakePredictServer::start(FakePredictState::default());
    let mut bad_tick = tick_server.config();
    bad_tick.tick_size = 0.001;
    let err = connect_predict_live_venue_with_limits(bad_tick, fast_limits())
        .err()
        .expect("tick mismatch must fail startup");
    assert!(err.to_string().contains("tick_size"), "{err}");

    // 3. Foreign-market resting order cancels own orders first, then refuses startup.
    let mut mixed_state = FakePredictState::default();
    mixed_state.open_orders.push(FakeOrderRecord {
        id: "own-1".to_owned(),
        market_id: TEST_MARKET_ID,
        order_hash: "0x1111".to_owned(),
        status: "OPEN".to_owned(),
    });
    mixed_state.open_orders.push(FakeOrderRecord {
        id: "foreign-1".to_owned(),
        market_id: 999999,
        order_hash: "0x2222".to_owned(),
        status: "OPEN".to_owned(),
    });
    let mixed_server = FakePredictServer::start(mixed_state);
    let err = connect_predict_live_venue_with_limits(mixed_server.config(), fast_limits())
        .err()
        .expect("foreign market resting order must refuse startup");
    assert!(err.to_string().contains("another market"), "{err}");
    assert_eq!(
        mixed_server.state.lock().unwrap().remove_calls,
        vec![vec!["own-1".to_owned()]]
    );

    // 4. Own-market resting orders are cleanly cancelled and startup succeeds.
    let mut own_state = FakePredictState::default();
    own_state.open_orders.push(FakeOrderRecord {
        id: "stale-1".to_owned(),
        market_id: TEST_MARKET_ID,
        order_hash: "0x3333".to_owned(),
        status: "OPEN".to_owned(),
    });
    let own_server = FakePredictServer::start(own_state);
    let (_venue, info) =
        connect_predict_live_venue_with_limits(own_server.config(), fast_limits()).unwrap();
    assert_eq!(info.definition.market_id, TEST_MARKET_ID);
    assert_eq!(
        own_server.state.lock().unwrap().remove_calls,
        vec![vec!["stale-1".to_owned()]]
    );
    assert_eq!(
        own_server.state.lock().unwrap().ws_saw_api_key_headers,
        vec![Some(TEST_API_KEY.to_owned())]
    );
}

#[test]
fn full_lifecycle_partial_and_full_fills_two_step_settlement_dedup_and_heartbeat() {
    let server = FakePredictServer::start(FakePredictState::default());
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();

    // Verify server heartbeat is echoed over RFC 7692 deflate WS.
    server.push_ws(
        r#"{"type":"M","topic":"heartbeat","data":1734567890123}"#.to_owned(),
        true,
    );
    let hb_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < hb_deadline {
        if server.state.lock().unwrap().ws_heartbeats_echoed == vec![1734567890123] {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        server.state.lock().unwrap().ws_heartbeats_echoed,
        vec![1734567890123]
    );

    // Submit a 10-share BUY at 0.40 USDT.
    venue
        .submit(submit_req("b1", Side::Buy, 0.40, 10.0, OrderType::Limit, true))
        .unwrap();
    let accepted = wait_for_events(&mut venue, 1);
    let venue_id = match &accepted[0] {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
        other => panic!("expected Accepted, got {other:?}"),
    };
    let hash = server
        .state
        .lock()
        .unwrap()
        .open_orders
        .iter()
        .find(|o| o.id == venue_id)
        .unwrap()
        .order_hash
        .clone();

    // Failed two-step settlement does not emit Filled.
    server.push_ws(
        format!(
            r#"{{"type":"M","topic":"predictWalletEvents/jwt-1","data":{{"type":"orderTransactionSubmitted","orderId":"{venue_id}","orderHash":"{hash}","settlementId":"fail-1"}}}}"#
        ),
        true,
    );
    server.push_ws(
        format!(
            r#"{{"type":"M","topic":"predictWalletEvents/jwt-1","data":{{"type":"orderTransactionFailed","orderId":"{venue_id}","orderHash":"{hash}","settlementId":"fail-1"}}}}"#
        ),
        true,
    );

    // Partial fill of 4 shares (fee 0.02 USDT) -> left_book == false.
    server.push_ws(
        format!(
            r#"{{"type":"M","topic":"predictWalletEvents/jwt-1","data":{{"type":"orderTransactionSubmitted","orderId":"{venue_id}","orderHash":"{hash}","settlementId":"fill-1"}}}}"#
        ),
        true,
    );
    server.push_ws(
        format!(
            r#"{{"type":"M","topic":"predictWalletEvents/jwt-1","data":{{"type":"orderTransactionSuccess","orderId":"{venue_id}","orderHash":"{hash}","settlementId":"fill-1","timestamp":1734567891000,"isMaker":true,"details":{{"marketId":5330286}},"fill":{{"executedSizeWei":"4000000000000000000","executedPriceWei":"400000000000000000","executedValueWei":"1600000000000000000"}},"fee":{{"amountWei":"20000000000000000","type":"COLLATERAL"}}}}}}"#
        ),
        true,
    );
    // Duplicate of fill-1 must be ignored.
    server.push_ws(
        format!(
            r#"{{"type":"M","topic":"predictWalletEvents/jwt-1","data":{{"type":"orderTransactionSuccess","orderId":"{venue_id}","orderHash":"{hash}","settlementId":"fill-1","timestamp":1734567891000,"isMaker":true,"details":{{"marketId":5330286}},"fill":{{"executedSizeWei":"4000000000000000000","executedPriceWei":"400000000000000000","executedValueWei":"1600000000000000000"}},"fee":{{"amountWei":"20000000000000000","type":"COLLATERAL"}}}}}}"#
        ),
        true,
    );
    // Remaining 6 shares -> full fill (left_book == true).
    server.push_ws(
        format!(
            r#"{{"type":"M","topic":"predictWalletEvents/jwt-1","data":{{"type":"orderTransactionSuccess","orderId":"{venue_id}","orderHash":"{hash}","settlementId":"fill-2","timestamp":1734567892000,"isMaker":false,"details":{{"marketId":5330286}},"fill":{{"executedSizeWei":"6000000000000000000","executedPriceWei":"400000000000000000","executedValueWei":"2400000000000000000"}},"fee":{{"amountWei":"30000000000000000","type":"COLLATERAL"}}}}}}"#
        ),
        true,
    );

    let fills = wait_for_events(&mut venue, 2);
    assert_eq!(fills.len(), 2);
    match &fills[0] {
        OrderEvent::Filled {
            fill_id,
            quantity,
            price,
            fee_quote,
            liquidity,
            left_book,
            ..
        } => {
            assert_eq!(fill_id, "fill-1");
            assert!((*quantity - 4.0).abs() < 1e-9);
            assert!((*price - 0.40).abs() < 1e-9);
            assert!((*fee_quote - 0.02).abs() < 1e-9);
            assert_eq!(*liquidity, FillLiquidity::Passive);
            assert!(!*left_book);
        }
        other => panic!("expected partial Filled, got {other:?}"),
    }
    match &fills[1] {
        OrderEvent::Filled {
            fill_id,
            quantity,
            fee_quote,
            liquidity,
            left_book,
            ..
        } => {
            assert_eq!(fill_id, "fill-2");
            assert!((*quantity - 6.0).abs() < 1e-9);
            assert!((*fee_quote - 0.03).abs() < 1e-9);
            assert_eq!(*liquidity, FillLiquidity::Aggressive);
            assert!(*left_book);
        }
        other => panic!("expected full Filled, got {other:?}"),
    }
    std::thread::sleep(Duration::from_millis(50));
    assert!(venue.poll().is_empty(), "duplicate fill must not emit");
}

#[test]
fn every_request_is_timed_sent_or_not() {
    let server = FakePredictServer::start(FakePredictState::default());
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();

    // 1. Local tick reject -> not sent (default timing).
    venue
        .submit(submit_req("bad-tick", Side::Buy, 0.425, 10.0, OrderType::Limit, false))
        .unwrap();
    // 2. Local min notional reject -> not sent.
    venue
        .submit(submit_req("low-val", Side::Buy, 0.40, 2.0, OrderType::Limit, false))
        .unwrap();
    // 3. Venue 400 PostOnlyWouldCross -> sent (send_start + send_done).
    server.state.lock().unwrap().reject_post_order_with =
        Some((400, "POST_ONLY order would cross book".to_owned()));
    venue
        .submit(submit_req("po-cross", Side::Buy, 0.50, 10.0, OrderType::Limit, true))
        .unwrap();
    // 4. Valid order -> sent.
    venue
        .submit(submit_req("ok-1", Side::Buy, 0.50, 10.0, OrderType::Limit, false))
        .unwrap();

    let events = wait_for_events(&mut venue, 4);
    assert!(matches!(&events[0], OrderEvent::Rejected { reason: RejectReason::InvalidPrice(_), .. }));
    assert!(matches!(&events[1], OrderEvent::Rejected { reason: RejectReason::BelowMinimumValue(_), .. }));
    assert!(matches!(&events[2], OrderEvent::Rejected { reason: RejectReason::PostOnlyWouldCross(_), .. }));
    let vid = match &events[3] {
        OrderEvent::Accepted { venue_order_id, .. } => Some(venue_order_id.clone()),
        other => panic!("expected Accepted, got {other:?}"),
    };

    let timed = venue.poll_action_lifecycle_timestamps();
    assert_eq!(timed.len(), 4);
    assert_eq!(timed[0].internal_order_id.as_str(), "bad-tick");
    assert!(timed[0].timing.send_start_ts.is_none());
    assert_eq!(timed[1].internal_order_id.as_str(), "low-val");
    assert!(timed[1].timing.send_start_ts.is_none());
    assert_eq!(timed[2].internal_order_id.as_str(), "po-cross");
    assert!(timed[2].timing.send_start_ts.is_some());
    assert!(timed[2].timing.send_done_ts.is_some());
    assert_eq!(timed[3].internal_order_id.as_str(), "ok-1");
    assert!(timed[3].timing.send_start_ts.is_some());
    assert!(timed[3].timing.send_done_ts.is_some());

    // 5. Sent Cancel + untracked local CancelRejected + CancelAll.
    venue
        .cancel(cancel_req("ok-1", vid, Side::Buy, 2_000))
        .unwrap();
    venue
        .cancel(cancel_req("ghost", None, Side::Buy, 2_001))
        .unwrap();
    let ce = wait_for_events(&mut venue, 2);
    assert!(matches!(&ce[0], OrderEvent::CancelAccepted { .. }));
    assert!(matches!(&ce[1], OrderEvent::CancelRejected { reason: RejectReason::OrderNotLive(_), .. }));
    let ct = venue.poll_action_lifecycle_timestamps();
    assert_eq!(ct.len(), 2);
    assert!(ct[0].timing.send_start_ts.is_some());
    assert!(ct[1].timing.send_start_ts.is_none());

    // Submit 2 orders and CancelAll.
    venue
        .submit(submit_req("ca-1", Side::Buy, 0.45, 5.0, OrderType::Limit, false))
        .unwrap();
    venue
        .submit(submit_req("ca-2", Side::Sell, 0.55, 5.0, OrderType::Limit, false))
        .unwrap();
    let _ = wait_for_events(&mut venue, 2);
    let _ = venue.poll_action_lifecycle_timestamps();
    venue
        .cancel_all(vec![
            cancel_req("ca-1", None, Side::Buy, 3_000),
            cancel_req("ca-2", None, Side::Sell, 3_001),
        ])
        .unwrap();
    let ca_ev = wait_for_events(&mut venue, 2);
    assert!(matches!(&ca_ev[0], OrderEvent::CancelAccepted { .. }));
    assert!(matches!(&ca_ev[1], OrderEvent::CancelAccepted { .. }));
    let ca_timed = venue.poll_action_lifecycle_timestamps();
    assert_eq!(ca_timed.len(), 2);
    assert!(ca_timed.iter().all(|t| t.timing.send_start_ts.is_some()));
}

#[test]
fn reconnect_recovery_ambiguous_submit_and_shutdown_cancel() {
    let server = FakePredictServer::start(FakePredictState::default());
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();

    // 1. Ambiguous HTTP 503 where order NEVER landed -> recovery resolves NotSent via 404.
    server.state.lock().unwrap().reject_post_order_with =
        Some((503, "gateway timeout".to_owned()));
    server.state.lock().unwrap().ambiguous_post_order_landed = false;
    venue
        .submit(submit_req("amb-miss", Side::Buy, 0.40, 5.0, OrderType::Limit, false))
        .unwrap();
    let ev = wait_for_events(&mut venue, 1);
    assert!(matches!(
        &ev[0],
        OrderEvent::Rejected {
            reason: RejectReason::NotSent(_),
            ..
        }
    ));
    wait_for_ws_connections(&server, &mut venue, 2);

    // 2. Ambiguous HTTP 503 where order ACTUALLY LANDED -> recovery cancels & closes it cleanly.
    server.state.lock().unwrap().reject_post_order_with =
        Some((503, "upstream timeout".to_owned()));
    server.state.lock().unwrap().ambiguous_post_order_landed = true;
    venue
        .submit(submit_req("amb-hit", Side::Buy, 0.40, 5.0, OrderType::Limit, false))
        .unwrap();
    let ev2 = wait_for_events(&mut venue, 2);
    assert!(matches!(&ev2[0], OrderEvent::Accepted { .. }));
    assert!(matches!(&ev2[1], OrderEvent::Expired { .. }));
    wait_for_ws_connections(&server, &mut venue, 3);

    // 3. system.reconnect triggers clean recovery and reconciles resting order + fill.
    venue
        .submit(submit_req("rec-1", Side::Buy, 0.50, 4.0, OrderType::Limit, false))
        .unwrap();
    let acc = wait_for_events(&mut venue, 1);
    let vid = match &acc[0] {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
        other => panic!("expected Accepted, got {other:?}"),
    };
    {
        let mut st = server.state.lock().unwrap();
        let hash = st.open_orders[0].order_hash.clone();
        st.open_orders.clear();
        st.orders_by_hash.get_mut(&hash).unwrap().status = "FILLED".to_owned();
        st.activity.push(FakeActivityRecord {
            settlement_id: "rest-fill-1".to_owned(),
            market_id: TEST_MARKET_ID,
            order_id: vid,
            order_hash: hash,
            shares_wei: "4000000000000000000".to_owned(),
            price_wei: "500000000000000000".to_owned(),
            fee_wei: "10000000000000000".to_owned(),
        });
        st.position_shares_wei += 4 * 10u128.pow(18);
    }
    server.push_ws(
        r#"{"type":"M","topic":"system","data":{"event":"reconnect","reason":"server_shutdown","graceMs":5000}}"#.to_owned(),
        true,
    );
    let rec_fills = wait_for_events(&mut venue, 1);
    assert!(matches!(&rec_fills[0], OrderEvent::Filled { fill_id, .. } if fill_id == "rest-fill-1"));
    wait_for_ws_connections(&server, &mut venue, 4);

    // 4. Graceful shutdown cancels resting orders on drop.
    venue
        .submit(submit_req("shut-1", Side::Sell, 0.60, 2.0, OrderType::Limit, false))
        .unwrap();
    let _ = wait_for_events(&mut venue, 1);
    let removes_before = server.state.lock().unwrap().remove_calls.len();
    drop(venue);
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if server.state.lock().unwrap().remove_calls.len() > removes_before {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(server.state.lock().unwrap().remove_calls.len() > removes_before);
    assert!(server.state.lock().unwrap().open_orders.is_empty());
}

#[test]
fn unknown_fill_and_balance_drift_trigger_fatal_and_cancel_open_orders() {
    // 1. Unknown WS fill triggers fatal and cancels open orders.
    let server = FakePredictServer::start(FakePredictState::default());
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();
    venue
        .submit(submit_req("live-1", Side::Buy, 0.40, 5.0, OrderType::Limit, false))
        .unwrap();
    let _ = wait_for_events(&mut venue, 1);

    server.push_ws(
        r#"{"type":"M","topic":"predictWalletEvents/jwt-1","data":{"type":"orderTransactionSuccess","orderId":"99999","orderHash":"0xdeadbeef","settlementId":"rogue-1","fill":{"executedSizeWei":"1000000000000000000","executedPriceWei":"500000000000000000","executedValueWei":"500000000000000000"}}}"#
            .to_owned(),
        true,
    );
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        let _ = venue.poll();
        if venue.check_health().is_err() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let fatal = venue.check_health().expect_err("unknown fill must be fatal");
    assert!(fatal.to_string().contains("unknown order"), "{fatal}");
    assert!(server.state.lock().unwrap().open_orders.is_empty());

    // 2. Unexplained balance drift after disconnect triggers fatal.
    let server2 = FakePredictServer::start(FakePredictState::default());
    let (mut venue2, _) =
        connect_predict_live_venue_with_limits(server2.config(), fast_limits()).unwrap();
    server2.state.lock().unwrap().position_shares_wei += 50 * 10u128.pow(18);
    server2.drop_ws();
    let deadline2 = Instant::now() + Duration::from_secs(4);
    while Instant::now() < deadline2 {
        let _ = venue2.poll();
        if venue2.check_health().is_err() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let fatal2 = venue2.check_health().expect_err("balance drift must be fatal");
    assert!(fatal2.to_string().contains("balance mismatch"), "{fatal2}");
}

#[test]
fn reactive_401_and_proactive_jwt_renewal_and_wallet_balances() {
    // 1. Reactive 401 on REST MUST immediately trigger WS re-subscribe with the
    //    new JWT generation WITHOUT relying on a short proactive timer mask!
    let server = FakePredictServer::start(FakePredictState::default());
    let mut cfg = server.config();
    cfg.jwt_ttl_override = Some(Duration::from_secs(3600));
    cfg.jwt_renew_after_override = Some(Duration::from_secs(3600));
    let (mut venue, _) = connect_predict_live_venue_with_limits(cfg, fast_limits()).unwrap();

    server.state.lock().unwrap().force_401_once = true;
    venue
        .submit(submit_req("jwt-1", Side::Buy, 0.45, 5.0, OrderType::Limit, false))
        .unwrap();
    let ev = wait_for_events(&mut venue, 1);
    assert!(matches!(&ev[0], OrderEvent::Accepted { .. }));
    assert_eq!(server.state.lock().unwrap().auth_count, 2);

    // WS reconnects immediately because rest.jwt_generation() != ws_jwt_generation.
    wait_for_ws_connections(&server, &mut venue, 2);
    let topics = server.state.lock().unwrap().ws_sub_topics.clone();
    assert!(topics.len() >= 2);
    assert_ne!(topics[0], topics[topics.len() - 1]);
    drop(venue);

    // 2. Separate proactive JWT renewal timer test (no 401) refreshes and re-subscribes WS.
    let server2 = FakePredictServer::start(FakePredictState::default());
    let mut cfg2 = server2.config();
    cfg2.jwt_ttl_override = Some(Duration::from_secs(60));
    cfg2.jwt_renew_after_override = Some(Duration::from_millis(200));
    let (mut venue2, _) = connect_predict_live_venue_with_limits(cfg2, fast_limits()).unwrap();
    wait_for_ws_connections(&server2, &mut venue2, 2);
    let topics2 = server2.state.lock().unwrap().ws_sub_topics.clone();
    assert!(topics2.len() >= 2);
    assert_ne!(topics2[0], topics2[topics2.len() - 1]);
    drop(venue2);

    // 3. Wallet balances return outcome shares at index 0 and optional USDT at index 1.
    let balances = read_predict_wallet_balances(&PredictBalanceParams {
        market_id: TEST_MARKET_ID,
        position_id: Some(TEST_POSITION_ID.to_owned()),
        outcome_label: "UP".to_owned(),
        network: PredictNetwork::Mainnet,
        wallet_type: PredictWalletType::Eoa,
        predict_account_address: None,
        private_key_hex: Zeroizing::new(TEST_PRIVATE_KEY.to_owned()),
        api_key: Some(PredictApiKey::new(TEST_API_KEY.to_owned()).unwrap()),
        rpc_url: Some(format!("{}/rpc", server.rest_url)),
        rest_url_override: Some(server.rest_url.clone()),
    })
    .unwrap();
    assert_eq!(balances.len(), 2);
    assert_eq!(balances[0].asset, "UP");
    assert_eq!(balances[0].amount, "100.000000");
    assert_eq!(balances[1].asset, "USDT");
    assert_eq!(balances[1].amount, "500.000000");
}

#[test]
fn testnet_omits_api_key_predict_account_signs_and_pending_noop_cancels_work() {
    let server = FakePredictServer::start(FakePredictState::default());
    let mut cfg = server.config();
    cfg.network = PredictNetwork::Testnet;
    cfg.api_key = None;
    cfg.wallet_type = PredictWalletType::PredictAccount;
    cfg.predict_account_address =
        Some("0x70997970C51812dc3A010C7d01b50e0d17dc79C8".to_owned());

    let (mut venue, _) = connect_predict_live_venue_with_limits(cfg, fast_limits()).unwrap();

    // Testnet must NEVER send x-api-key header on WS handshake.
    assert_eq!(server.state.lock().unwrap().ws_saw_api_key_headers, vec![None]);

    // Submit with Predict Account (Kernel v0.3.1) and test pending cancel -> WS orderCancelled.
    venue
        .submit(submit_req("pa-1", Side::Buy, 0.50, 5.0, OrderType::Limit, true))
        .unwrap();
    let acc = wait_for_events(&mut venue, 1);
    let vid = match &acc[0] {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.clone(),
        other => panic!("expected Accepted, got {other:?}"),
    };
    let hash = server.state.lock().unwrap().open_orders[0].order_hash.clone();

    // Remove returns pending -> does NOT emit CancelRejected; waits for WS orderCancelled.
    server.state.lock().unwrap().remove_mode_pending_once = true;
    venue
        .cancel(cancel_req("pa-1", Some(vid.clone()), Side::Buy, 2_000))
        .unwrap();
    std::thread::sleep(Duration::from_millis(60));
    assert!(venue.poll().is_empty(), "pending remove must wait for WS confirmation");

    server.push_ws(
        format!(
            r#"{{"type":"M","topic":"predictWalletEvents/jwt-1","data":{{"type":"orderCancelled","orderId":"{}","orderHash":"{hash}","timestampMs":1734567910000}}}}"#,
            vid.as_str()
        ),
        true,
    );
    let cancelled = wait_for_events(&mut venue, 1);
    assert!(matches!(&cancelled[0], OrderEvent::CancelAccepted { .. }));

    // Submit another order and verify noop remove emits CancelRejected(OrderNotLive).
    venue
        .submit(submit_req("pa-2", Side::Sell, 0.60, 5.0, OrderType::Limit, false))
        .unwrap();
    let acc2 = wait_for_events(&mut venue, 1);
    let vid2 = match &acc2[0] {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.clone(),
        other => panic!("expected Accepted, got {other:?}"),
    };
    server.state.lock().unwrap().remove_mode_noop_once = true;
    venue
        .cancel(cancel_req("pa-2", Some(vid2), Side::Sell, 2_001))
        .unwrap();
    let noop_ev = wait_for_events(&mut venue, 1);
    assert!(matches!(
        &noop_ev[0],
        OrderEvent::CancelRejected {
            reason: RejectReason::OrderNotLive(_),
            ..
        }
    ));
}

#[test]
fn order_manager_e2e_ws_to_rest_dedup_async_reject_and_missed_failed_settlement() {
    use monte_actors::OrderIntent;
    use monte_core::{ActorId, StrategyId};
    use monte_execution::{OrderManager, OrderRequest, OrderStatus};

    let server = FakePredictServer::start(FakePredictState::default());
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();

    let instrument = harness::test_instrument();
    let actor = ActorId::from("quoter-1");
    let mut om = OrderManager::new(StrategyId::from("strat-1"));

    // 1. Submit order via OrderManager -> 201 Accepted -> async WS orderNotAccepted (rejectedPostOnly).
    // Must transition cleanly in OrderManager without InvalidTransition!
    let reqs = om
        .apply_intents(
            vec![OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 0.45,
                quantity: 5.0,
                post_only: true,
            }],
            1_000,
        )
        .unwrap();
    let sub1 = match &reqs[0] {
        OrderRequest::Submit(r) => r.clone(),
        other => panic!("expected Submit, got {other:?}"),
    };
    venue.submit(sub1.clone()).unwrap();
    let acc1 = wait_for_events(&mut venue, 1);
    for ev in acc1 {
        om.apply_order_event(ev)
            .expect("Accepted must apply cleanly to OrderManager");
    }
    let (vid1, hash1) = {
        let st = server.state.lock().unwrap();
        (st.open_orders[0].id.clone(), st.open_orders[0].order_hash.clone())
    };
    server.state.lock().unwrap().open_orders.clear();
    server.push_ws(
        format!(
            r#"{{"type":"M","topic":"predictWalletEvents/jwt-1","data":{{"type":"orderNotAccepted","orderId":"{vid1}","orderHash":"{hash1}","reason":"rejectedPostOnly","timestamp":1734567910000,"details":{{"marketId":{TEST_MARKET_ID}}}}}}}"#
        ),
        true,
    );
    let na_evs = wait_for_events(&mut venue, 1);
    for ev in na_evs {
        om.apply_order_event(ev)
            .expect("async orderNotAccepted after 201 Accepted must close cleanly in OrderManager");
    }
    assert_eq!(
        om.orders().get(&sub1.internal_order_id).unwrap().status,
        OrderStatus::Expired
    );

    // 2. Submit order -> WS fill (settlementId only, NO txHash) -> disconnect ->
    // REST MATCH_SUCCESS (txHash only, NO settlementId) -> ZERO duplicate fills!
    let reqs2 = om
        .apply_intents(
            vec![OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 0.50,
                quantity: 4.0,
                post_only: false,
            }],
            2_000,
        )
        .unwrap();
    let sub2 = match &reqs2[0] {
        OrderRequest::Submit(r) => r.clone(),
        other => panic!("expected Submit, got {other:?}"),
    };
    venue.submit(sub2.clone()).unwrap();
    for ev in wait_for_events(&mut venue, 1) {
        om.apply_order_event(ev).unwrap();
    }
    let (vid2, hash2) = {
        let st = server.state.lock().unwrap();
        (st.open_orders[0].id.clone(), st.open_orders[0].order_hash.clone())
    };
    server.push_ws(
        format!(
            r#"{{"type":"M","topic":"predictWalletEvents/jwt-1","data":{{"type":"orderTransactionSuccess","orderId":"{vid2}","orderHash":"{hash2}","settlementId":"ws-only-sid-1","timestamp":1734567920000,"isMaker":true,"details":{{"marketId":{TEST_MARKET_ID}}},"fill":{{"executedSizeWei":"4000000000000000000","executedPriceWei":"500000000000000000","executedValueWei":"2000000000000000000"}},"fee":{{"amountWei":"0","type":"COLLATERAL"}}}}}}"#
        ),
        true,
    );
    for ev in wait_for_events(&mut venue, 1) {
        om.apply_order_event(ev).unwrap();
    }
    assert_eq!(
        om.orders().get(&sub2.internal_order_id).unwrap().status,
        OrderStatus::Filled
    );
    {
        let mut st = server.state.lock().unwrap();
        st.open_orders.clear();
        st.orders_by_hash.get_mut(&hash2).unwrap().status = "FILLED".to_owned();
        st.position_shares_wei += 4 * 10u128.pow(18);
        // Official REST MATCH_SUCCESS carries a txHash (`0xtxhash99`), NOT `ws-only-sid-1`.
        st.activity.push(FakeActivityRecord {
            settlement_id: "0xtxhash99".to_owned(),
            market_id: TEST_MARKET_ID,
            order_id: vid2,
            order_hash: hash2,
            shares_wei: "4000000000000000000".to_owned(),
            price_wei: "500000000000000000".to_owned(),
            fee_wei: "0".to_owned(),
        });
    }

    // 3. Submit order -> WS orderTransactionSubmitted -> disconnect BEFORE failed tx arrives ->
    // order cancelled & balance matches -> recovery must NOT deadlock on stale pending_settlements!
    let reqs3 = om
        .apply_intents(
            vec![OrderIntent::SubmitLimit {
                actor_id: actor,
                instrument,
                side: Side::Buy,
                price: 0.40,
                quantity: 5.0,
                post_only: false,
            }],
            3_000,
        )
        .unwrap();
    let sub3 = match &reqs3[0] {
        OrderRequest::Submit(r) => r.clone(),
        other => panic!("expected Submit, got {other:?}"),
    };
    venue.submit(sub3.clone()).unwrap();
    for ev in wait_for_events(&mut venue, 1) {
        om.apply_order_event(ev).unwrap();
    }
    let (vid3, hash3) = {
        let st = server.state.lock().unwrap();
        (st.open_orders[0].id.clone(), st.open_orders[0].order_hash.clone())
    };
    server.push_ws(
        format!(
            r#"{{"type":"M","topic":"predictWalletEvents/jwt-1","data":{{"type":"orderTransactionSubmitted","orderId":"{vid3}","orderHash":"{hash3}","settlementId":"reverted-during-disconnect","isMaker":true,"details":{{"marketId":{TEST_MARKET_ID}}}}}}}"#
        ),
        true,
    );
    std::thread::sleep(Duration::from_millis(40));
    server.push_ws(
        r#"{"type":"M","topic":"system","data":{"event":"reconnect","reason":"server_shutdown","graceMs":5000}}"#
            .to_owned(),
        true,
    );
    // Recovery cancels sub3, reconciles activity (zero duplicate fill on sub2!),
    // verifies balance, clears stale pending_settlements, and reconnects WS #2.
    for ev in wait_for_events(&mut venue, 1) {
        om.apply_order_event(ev)
            .expect("recovery close of sub3 must apply cleanly to OrderManager");
    }
    wait_for_ws_connections(&server, &mut venue, 2);
    venue
        .check_health()
        .expect("worker must stay healthy after cross-channel dedup and missed failed settlement");
    assert_eq!(
        om.orders().get(&sub3.internal_order_id).unwrap().status,
        OrderStatus::Expired
    );
}

#[test]
fn remove_orders_chunks_batches_over_100() {
    use crate::predict::rest::{MAX_REMOVE_BATCH, PredictRestClient};
    use crate::predict::signing::PredictSigner;

    let server = FakePredictServer::start(FakePredictState::default());
    let signer = PredictSigner::new(
        TEST_PRIVATE_KEY,
        PredictNetwork::Mainnet,
        PredictWalletType::Eoa,
        None,
    )
    .unwrap();
    let rest = PredictRestClient::new(
        server.rest_url.clone(),
        PredictNetwork::Mainnet,
        Some(PredictApiKey::new(TEST_API_KEY.to_owned()).unwrap()),
        signer,
    )
    .unwrap();

    let ids: Vec<String> = (1..=105).map(|i| i.to_string()).collect();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        rest.authenticate().await.unwrap();
        let resp = rest.remove_orders_by_id(&ids).await.unwrap();
        assert_eq!(resp.noop.len(), 105);
    });
    let calls = server.state.lock().unwrap().remove_calls.clone();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].len(), MAX_REMOVE_BATCH);
    assert_eq!(calls[1].len(), 5);
}
