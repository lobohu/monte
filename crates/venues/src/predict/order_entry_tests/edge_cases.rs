//! Extended Fake-Venue E2E tests covering all adversarial P0/P1/P2 invariants
//! and Section 3 test-matrix scenarios.

use super::fast_limits;
use super::harness::{
    FakeActivityRecord, FakeOrderRecord, FakePredictServer, FakePredictState, TEST_API_KEY,
    TEST_MARKET_ID, TEST_POSITION_ID, TEST_PRIVATE_KEY, cancel_req, submit_req, test_instrument,
    wait_for_events, wait_for_ws_connections,
};
use crate::predict::live::{
    PredictBalanceClient, PredictBalanceParams, connect_predict_live_venue_with_limits,
};
use crate::predict::rest::PredictApiKey;
use crate::predict::signing::{PredictNetwork, PredictWalletType};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId};
use monte_execution::{
    ExecutionVenue, OrderEvent, RejectReason, ReplaceOrderRequest, SubmitOrderRequest,
};
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

#[test]
fn balance_client_reuses_jwt_and_rpc_uses_zero_auth_calls() {
    // 1. With rpc_url configured: repeated reads hit BSC eth_call with ZERO /v1/auth calls.
    let server = FakePredictServer::start(FakePredictState::default());
    let mut client = PredictBalanceClient::new(&PredictBalanceParams {
        market_id: TEST_MARKET_ID,
        position_id: None, // also verifies position_id caching on first read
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
    for _ in 0..3 {
        let bals = client.read().unwrap();
        assert_eq!(bals.len(), 2);
        assert_eq!(bals[0].asset, "UP");
        assert_eq!(bals[0].amount, "100.000000");
        assert_eq!(bals[1].asset, "USDT");
        assert_eq!(bals[1].amount, "500.000000");
    }
    assert_eq!(server.state.lock().unwrap().auth_count, 0);

    // 2. Without rpc_url: repeated reads reuse persistent JWT (exactly 1 /v1/auth call).
    let mut rest_only = PredictBalanceClient::new(&PredictBalanceParams {
        market_id: TEST_MARKET_ID,
        position_id: Some(TEST_POSITION_ID.to_owned()),
        outcome_label: "UP".to_owned(),
        network: PredictNetwork::Mainnet,
        wallet_type: PredictWalletType::Eoa,
        predict_account_address: None,
        private_key_hex: Zeroizing::new(TEST_PRIVATE_KEY.to_owned()),
        api_key: Some(PredictApiKey::new(TEST_API_KEY.to_owned()).unwrap()),
        rpc_url: None,
        rest_url_override: Some(server.rest_url.clone()),
    })
    .unwrap();
    for _ in 0..3 {
        let bals = rest_only.read().unwrap();
        assert_eq!(bals.len(), 1);
        assert_eq!(bals[0].amount, "100.000000");
    }
    assert_eq!(server.state.lock().unwrap().auth_count, 1);
}

#[test]
fn reverse_rest_to_ws_dedup_and_shares_fee_reconcile_end_to_end() {
    let mut init = FakePredictState::default();
    init.activity_fee_in_shares = true;
    let server = FakePredictServer::start(init);
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();

    // Submit Buy 10.0 @ 0.50; simulate disconnect where REST MATCH_SUCCESS lands FIRST
    // with SHARES fee = 0.2 shares -> net shares = +9.8 (balance = 109.8).
    venue
        .submit(submit_req("rev-1", Side::Buy, 0.50, 10.0, OrderType::Limit, false))
        .unwrap();
    let acc = wait_for_events(&mut venue, 1);
    assert!(matches!(&acc[0], OrderEvent::Accepted { .. }));

    let (vid, hash) = {
        let mut st = server.state.lock().unwrap();
        let rec = st.open_orders.remove(0);
        if let Some(r) = st.orders_by_hash.get_mut(&rec.order_hash) {
            r.status = "FILLED".to_owned();
        }
        st.position_shares_wei = 109_800_000_000_000_000_000;
        st.activity.push(FakeActivityRecord {
            settlement_id: "0xtx-rest-first".to_owned(),
            market_id: TEST_MARKET_ID,
            order_id: rec.id.clone(),
            order_hash: rec.order_hash.clone(),
            shares_wei: "10000000000000000000".to_owned(),
            price_wei: "500000000000000000".to_owned(),
            fee_wei: "200000000000000000".to_owned(),
        });
        (rec.id, rec.order_hash)
    };

    // Drop WS to force REST reconciliation of the SHARES-fee fill (must pass balance check!).
    server.drop_ws();
    let mut evs = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        evs.extend(venue.poll());
        if server.state.lock().unwrap().ws_connections >= 2 && !evs.is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(server.state.lock().unwrap().ws_connections >= 2);
    assert_eq!(evs.len(), 1, "expected 1 reconciled fill event, got {evs:?}");
    match &evs[0] {
        OrderEvent::Filled {
            quantity,
            fee_quote,
            left_book,
            ..
        } => {
            assert!((*quantity - 10.0).abs() < 1e-9);
            assert!((*fee_quote - 0.10).abs() < 1e-9);
            assert!(*left_book);
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // Now push a late WS duplicate (settlementId only, NO txHash) on the new WS -> MUST dedup!
    server.push_ws(
        format!(
            r#"{{"type":"M","topic":"predictWalletEvents/jwt-1","data":{{"type":"orderTransactionSuccess","orderId":"{vid}","orderHash":"{hash}","settlementId":"late-ws-sid-1","timestamp":1734567950000,"isMaker":false,"details":{{"marketId":{TEST_MARKET_ID}}},"fill":{{"executedSizeWei":"10000000000000000000","executedPriceWei":"500000000000000000","executedValueWei":"5000000000000000000"}},"fee":{{"amountWei":"200000000000000000","type":"SHARES"}}}}}}"#
        ),
        true,
    );
    std::thread::sleep(Duration::from_millis(80));
    assert!(venue.poll().is_empty(), "late WS duplicate must be dropped");
}

#[test]
fn http_200_create_order_success_false_rejects_without_disconnect() {
    let server = FakePredictServer::start(FakePredictState::default());
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();

    server.state.lock().unwrap().reject_post_order_with =
        Some((200, "create_order_min_order_value_not_met".to_owned()));
    venue
        .submit(submit_req("s200-1", Side::Buy, 0.50, 4.0, OrderType::Limit, false))
        .unwrap();
    let evs = wait_for_events(&mut venue, 1);
    assert!(matches!(
        &evs[0],
        OrderEvent::Rejected {
            reason: RejectReason::BelowMinimumValue(_),
            ..
        }
    ));
    // Must NOT have triggered WS disconnect / reconnect.
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(server.state.lock().unwrap().ws_connections, 1);
}

#[test]
fn speed_bump_remove_rejected_and_exit_cancel_retry() {
    let server = FakePredictServer::start(FakePredictState::default());
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();

    venue
        .submit(submit_req("sb-1", Side::Buy, 0.45, 5.0, OrderType::Limit, true))
        .unwrap();
    let acc = wait_for_events(&mut venue, 1);
    let vid = match &acc[0] {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
        other => panic!("expected Accepted, got {other:?}"),
    };

    // 1. Speed-bump rejection (`rejected: [vid]`) maps to VenueError, NOT OrderNotLive.
    server.state.lock().unwrap().remove_mode_rejected_count = 1;
    venue.cancel(cancel_req("sb-1", Some(VenueOrderId::from(vid)), Side::Buy, 2_000)).unwrap();
    let rej = wait_for_events(&mut venue, 1);
    assert!(matches!(
        &rej[0],
        OrderEvent::CancelRejected {
            reason: RejectReason::VenueError(_),
            ..
        }
    ));
    assert_eq!(server.state.lock().unwrap().open_orders.len(), 1);

    // 2. On drop/exit, speed-bump rejects BOTH remove-by-id and remove-by-hash on attempt 0;
    //    cancel_all_on_exit must sleep/backoff and retry on attempt 1 to clear!
    server.state.lock().unwrap().remove_mode_rejected_count = 2;
    drop(venue);
    let deadline = Instant::now() + Duration::from_secs(3);
    while !server.state.lock().unwrap().open_orders.is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(server.state.lock().unwrap().open_orders.is_empty());
    assert!(server.state.lock().unwrap().remove_calls.len() >= 3);
}

#[test]
fn remove_by_hash_on_omitted_order_id_and_ambiguous_submit_intercept() {
    let mut init = FakePredictState::default();
    init.omit_order_id_on_create = true;
    let server = FakePredictServer::start(init);
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();

    // 1. POST /v2/orders omits orderId -> OrderManager echoes Accepted.venue_order_id
    //    (which is the order_hash) back into cancel() and cancel_all(); worker MUST
    //    still route both to POST /v2/orders/remove-by-hash and NEVER /v2/orders/remove.
    venue
        .submit(submit_req("rbh-1", Side::Buy, 0.50, 4.0, OrderType::Limit, false))
        .unwrap();
    let acc = wait_for_events(&mut venue, 1);
    let echoed_hash_vid = match &acc[0] {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.clone(),
        other => panic!("expected Accepted, got {other:?}"),
    };
    venue
        .cancel(cancel_req("rbh-1", Some(echoed_hash_vid), Side::Buy, 2_000))
        .unwrap();
    let cxl = wait_for_events(&mut venue, 1);
    assert!(matches!(&cxl[0], OrderEvent::CancelAccepted { .. }));
    assert_eq!(server.state.lock().unwrap().remove_by_hash_calls.len(), 1);
    assert!(server.state.lock().unwrap().remove_calls.is_empty());

    // Also verify cancel_all with echoed hash venue_order_id uses remove-by-hash.
    venue
        .submit(submit_req("rbh-2", Side::Buy, 0.50, 4.0, OrderType::Limit, false))
        .unwrap();
    let acc2 = wait_for_events(&mut venue, 1);
    let echoed_hash_vid2 = match &acc2[0] {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.clone(),
        other => panic!("expected Accepted, got {other:?}"),
    };
    venue
        .cancel_all(vec![cancel_req(
            "rbh-2",
            Some(echoed_hash_vid2),
            Side::Buy,
            2_500,
        )])
        .unwrap();
    let cxl2 = wait_for_events(&mut venue, 1);
    assert!(matches!(&cxl2[0], OrderEvent::CancelAccepted { .. }));
    assert_eq!(server.state.lock().unwrap().remove_by_hash_calls.len(), 2);
    assert!(server.state.lock().unwrap().remove_calls.is_empty());

    // 2. Ambiguous 503 submit (order never landed) with first remove-by-hash
    //    speed-bump rejected -> recovery MUST retry remove-by-hash until accepted,
    //    wait 2x 404 grace, and finalize Rejected(NotSent).
    {
        let mut st = server.state.lock().unwrap();
        st.reject_post_order_with = Some((503, "gateway timeout".to_owned()));
        st.remove_mode_rejected_count = 1;
    }
    venue
        .submit(submit_req("rbh-amb", Side::Buy, 0.50, 4.0, OrderType::Limit, false))
        .unwrap();
    let mut evs = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        evs.extend(venue.poll());
        if server.state.lock().unwrap().ws_connections >= 2 && !evs.is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(server.state.lock().unwrap().ws_connections >= 2);
    assert_eq!(evs.len(), 1, "expected 1 Rejected(NotSent) event, got {evs:?}");
    assert!(matches!(
        &evs[0],
        OrderEvent::Rejected {
            reason: RejectReason::NotSent(_),
            ..
        }
    ));
    // 2 explicit hash cancels + at least 2 recovery remove-by-hash attempts (1st rejected, 2nd succeeded).
    assert!(server.state.lock().unwrap().remove_by_hash_calls.len() >= 4);
}

#[test]
fn ioc_low_price_sell_wrong_instrument_and_replace_handling() {
    let server = FakePredictServer::start(FakePredictState::default());
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();

    // 1. IOC Buy and low-price IOC Sell (0.10 x 2.0 = 0.20 USDT < 1.0) both succeed.
    venue
        .submit(submit_req("ioc-buy", Side::Buy, 0.50, 4.0, OrderType::Ioc, false))
        .unwrap();
    venue
        .submit(submit_req("ioc-sell", Side::Sell, 0.10, 2.0, OrderType::Ioc, false))
        .unwrap();
    let evs = wait_for_events(&mut venue, 2);
    assert!(matches!(&evs[0], OrderEvent::Accepted { .. }));
    assert!(matches!(&evs[1], OrderEvent::Accepted { .. }));
    {
        let st = server.state.lock().unwrap();
        assert_eq!(st.post_order_bodies.len(), 2);
        assert!(st.post_order_bodies[0].contains("\"timeInForce\":\"IOC\""));
        assert!(!st.post_order_bodies[0].contains("isPostOnly"));
        assert!(st.post_order_bodies[1].contains("\"timeInForce\":\"IOC\""));
    }

    // 2. IOC + post_only rejected locally as InvalidOrder.
    venue
        .submit(submit_req("ioc-po", Side::Buy, 0.50, 4.0, OrderType::Ioc, true))
        .unwrap();
    let ev_po = wait_for_events(&mut venue, 1);
    assert!(matches!(
        &ev_po[0],
        OrderEvent::Rejected {
            reason: RejectReason::InvalidOrder(_),
            ..
        }
    ));

    // 3. Wrong instrument rejected locally as InvalidOrder (P1-4).
    let wrong_req = SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from("wrong-inst"),
        actor_id: ActorId::from("actor-1"),
        instrument: InstrumentId::from("PREDICT.WRONG_MARKET_UP_00000000"),
        side: Side::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: 0.50,
        quantity: 4.0,
        post_only: false,
        reference_price: None,
    };
    venue.submit(wrong_req).unwrap();
    let ev_wrong = wait_for_events(&mut venue, 1);
    assert!(matches!(
        &ev_wrong[0],
        OrderEvent::Rejected {
            reason: RejectReason::InvalidOrder(_),
            ..
        }
    ));

    // 4. Native Replace rejected locally without network round-trip.
    let rep = ReplaceOrderRequest {
        cancel: cancel_req("ioc-buy", None, Side::Buy, 2_000),
        submit: SubmitOrderRequest {
            timestamp: 2_000,
            internal_order_id: InternalOrderId::from("rep-child"),
            actor_id: ActorId::from("actor-1"),
            instrument: test_instrument(),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 0.51,
            quantity: 4.0,
            post_only: true,
            reference_price: None,
        },
    };
    venue.replace(rep).unwrap();
    let rep_evs = wait_for_events(&mut venue, 2);
    assert!(rep_evs.iter().any(|e| matches!(e, OrderEvent::CancelRejected { .. })));
    assert!(rep_evs.iter().any(|e| matches!(
        e,
        OrderEvent::Rejected {
            reason: RejectReason::InvalidOrder(_),
            ..
        }
    )));
}

#[test]
fn malformed_ws_frame_disconnects_and_three_consecutive_turn_fatal() {
    let server = FakePredictServer::start(FakePredictState::default());
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();

    // 1st malformed predictWalletEvents frame -> disconnect & recover cleanly.
    server.push_ws(
        r#"{"type":"M","topic":"predictWalletEvents/jwt-1","data":{"broken":true}}"#.to_owned(),
        true,
    );
    wait_for_ws_connections(&server, &mut venue, 2);

    // 2nd malformed frame -> disconnect & recover cleanly.
    server.push_ws(
        r#"{"type":"M","topic":"predictWalletEvents/jwt-1","data":{"broken":true}}"#.to_owned(),
        true,
    );
    wait_for_ws_connections(&server, &mut venue, 3);

    // 3rd consecutive malformed frame -> Fatal!
    server.push_ws(
        r#"{"type":"M","topic":"predictWalletEvents/jwt-1","data":{"broken":true}}"#.to_owned(),
        true,
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let _ = venue.poll();
        if venue.check_health().is_err() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let fatal = venue
        .check_health()
        .expect_err("3 consecutive malformed WS frames must trigger Fatal");
    assert!(fatal.to_string().contains("consecutive malformed"), "{fatal}");
}

#[test]
fn ws_silence_timeout_triggers_reconnect() {
    let server = FakePredictServer::start(FakePredictState::default());
    let mut cfg = server.config();
    cfg.ws_silence_timeout_override = Some(Duration::from_millis(120));
    let (mut venue, _) = connect_predict_live_venue_with_limits(cfg, fast_limits()).unwrap();

    wait_for_ws_connections(&server, &mut venue, 2);
    assert!(server.state.lock().unwrap().ws_connections >= 2);
}

#[test]
fn startup_refuses_when_resting_order_cannot_be_cancelled_in_three_rounds() {
    let mut init = FakePredictState::default();
    init.open_orders.push(FakeOrderRecord {
        id: "stuck-999".to_owned(),
        market_id: TEST_MARKET_ID,
        order_hash: "0xstuck999".to_owned(),
        status: "OPEN".to_owned(),
    });
    // Reject all startup remove attempts across all 3 startup rounds.
    init.remove_mode_rejected_count = 10;
    let server = FakePredictServer::start(init);
    let err = connect_predict_live_venue_with_limits(server.config(), fast_limits())
        .err()
        .expect("startup must refuse when resting order cannot be cancelled");
    assert!(err.to_string().contains("Predict"), "{err}");
    assert!(server.state.lock().unwrap().remove_calls.len() >= 3);
}

#[test]
fn slow_rest_submit_does_not_block_ws_heartbeat_or_concurrent_cancel() {
    let server = FakePredictServer::start(FakePredictState::default());
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();

    // Place a resting order first while POST /v2/orders is fast.
    venue
        .submit(submit_req("rest-fast", Side::Buy, 0.45, 4.0, OrderType::Limit, true))
        .unwrap();
    let acc = wait_for_events(&mut venue, 1);
    let vid = match &acc[0] {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.clone(),
        other => panic!("expected Accepted, got {other:?}"),
    };

    // Now delay POST /v2/orders by 300ms, submit slow-1, and immediately send
    // BOTH a WS heartbeat AND a Cancel for rest-fast.
    server.state.lock().unwrap().post_order_delay_ms = 300;
    let started = Instant::now();
    venue
        .submit(submit_req("slow-1", Side::Buy, 0.50, 4.0, OrderType::Limit, false))
        .unwrap();
    std::thread::sleep(Duration::from_millis(20));
    venue
        .cancel(cancel_req("rest-fast", Some(vid), Side::Buy, 2_000))
        .unwrap();
    server.push_ws(
        r#"{"type":"M","topic":"heartbeat","data":1734567999000}"#.to_owned(),
        false,
    );

    // BOTH heartbeat echo AND CancelAccepted(rest-fast) must complete well BEFORE
    // the 300ms slow submit finishes (proving FuturesUnordered decoupling).
    let deadline = Instant::now() + Duration::from_millis(220);
    let mut echoed_fast = false;
    let mut cancelled_fast = false;
    let mut delayed_accepted = false;
    while Instant::now() < deadline {
        for ev in venue.poll() {
            match ev {
                OrderEvent::CancelAccepted {
                    internal_order_id, ..
                } if internal_order_id.as_str() == "rest-fast" => {
                    cancelled_fast = true;
                }
                OrderEvent::Accepted {
                    internal_order_id, ..
                } if internal_order_id.as_str() == "slow-1" => {
                    delayed_accepted = true;
                }
                _ => {}
            }
        }
        if server
            .state
            .lock()
            .unwrap()
            .ws_heartbeats_echoed
            .contains(&1734567999000)
        {
            echoed_fast = true;
        }
        if echoed_fast && cancelled_fast {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        echoed_fast,
        "WS heartbeat echo was blocked by slow REST submit (elapsed={:?})",
        started.elapsed()
    );
    assert!(
        cancelled_fast,
        "Cancel of independent resting order was blocked behind slow REST submit (elapsed={:?})",
        started.elapsed()
    );

    // And the delayed submit still completes normally afterwards.
    if !delayed_accepted {
        let evs = wait_for_events(&mut venue, 1);
        assert!(matches!(
            &evs[0],
            OrderEvent::Accepted {
                internal_order_id, ..
            } if internal_order_id.as_str() == "slow-1"
        ));
    }
}

#[test]
fn reconnect_refreshes_jwt_when_ws_subscribe_rejects_stale_token() {
    let server = FakePredictServer::start(FakePredictState::default());
    let (mut venue, _) =
        connect_predict_live_venue_with_limits(server.config(), fast_limits()).unwrap();
    assert_eq!(server.state.lock().unwrap().auth_count, 1);

    // Reject the first reconnect WS subscribe (simulating JWT revoked right after
    // settlement); recover() must mint a fresh JWT on retry and succeed.
    server.state.lock().unwrap().reject_ws_sub_once = true;
    server.drop_ws();

    wait_for_ws_connections(&server, &mut venue, 3);
    assert!(venue.check_health().is_ok());
    let st = server.state.lock().unwrap();
    assert!(st.auth_count >= 2, "expected reconnect retry to re-authenticate");
    assert_ne!(
        st.ws_sub_topics[0],
        *st.ws_sub_topics.last().unwrap(),
        "expected fresh JWT topic after WS subscribe rejection"
    );
}
