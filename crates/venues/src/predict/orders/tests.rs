use super::*;
use crate::predict::rest::normalize_epoch_to_ns;
use monte_execution::FillLiquidity;

#[test]
fn parses_ws_heartbeat_reconnect_subscribe_and_wallet_events() {
    let hb = parse_ws_frame(r#"{"type":"M","topic":"heartbeat","data":1734567890123}"#).unwrap();
    assert!(matches!(hb, PredictWsFrame::Heartbeat(1734567890123)));

    let rc = parse_ws_frame(
        r#"{"type":"M","topic":"system","data":{"event":"reconnect","reason":"server_shutdown","graceMs":7431}}"#,
    )
    .unwrap();
    assert!(matches!(rc, PredictWsFrame::SystemReconnect));

    let bad = parse_ws_frame(
        r#"{"type":"R","requestId":-1,"success":false,"error":{"code":"invalid_json"}}"#,
    )
    .unwrap();
    assert!(matches!(
        bad,
        PredictWsFrame::SubscribeResponse {
            request_id: Some(-1),
            success: false,
            ..
        }
    ));

    let ev = parse_ws_frame(
        r#"{"type":"M","topic":"predictWalletEvents/jwt","data":{"type":"orderTransactionSuccess","orderId":"42","orderHash":"0xabc","settlementId":"settle-1","timestamp":1734567890000,"isMaker":true,"details":{"marketId":5330286},"fill":{"executedSizeWei":"5000000000000000000","executedPriceWei":"400000000000000000","executedValueWei":"2000000000000000000"},"fee":{"amountWei":"10000000000000000","type":"COLLATERAL"}}}"#,
    )
    .unwrap();
    match ev {
        PredictWsFrame::WalletEvent(payload) => {
            assert_eq!(payload.event_type, "orderTransactionSuccess");
            assert_eq!(payload.order_id.as_deref(), Some("42"));
            assert_eq!(payload.resolved_market_id(), Some(5330286));
            assert_eq!(payload.is_maker, Some(true));
            assert_eq!(payload.venue_ts_ns(), Some(1_734_567_890_000_000_000));
        }
        other => panic!("expected WalletEvent, got {other:?}"),
    }

    assert_eq!(
        normalize_epoch_to_ns(1_734_567_890_123_456),
        Some(1_734_567_890_123_456_000)
    );
}

#[test]
fn two_step_settlement_cross_channel_dedup_and_batch_tx_work() {
    let mut tracker = PredictOrderTracker::new(5330286);
    let id1 = InternalOrderId::from("ord-1");
    let id2 = InternalOrderId::from("ord-2");
    tracker.register_pending(id1.clone(), "0xaaaa", Side::Buy, 0.40, 10.0);
    tracker.register_pending(id2.clone(), "0xbbbb", Side::Buy, 0.40, 5.0);

    let sub_ev: WalletEventPayload = serde_json::from_str(
        r#"{"type":"orderTransactionSubmitted","orderId":"99","orderHash":"0xAAAA","settlementId":"s1","isMaker":true,"details":{"marketId":5330286}}"#,
    )
    .unwrap();
    assert!(tracker.on_wallet_event(&sub_ev, 100).unwrap().is_empty());
    assert!(tracker.has_pending_settlements());

    let fail_ev: WalletEventPayload = serde_json::from_str(
        r#"{"type":"orderTransactionFailed","orderHash":"0xaaaa","settlementId":"s1"}"#,
    )
    .unwrap();
    assert!(tracker.on_wallet_event(&fail_ev, 200).unwrap().is_empty());
    assert!(!tracker.has_pending_settlements());

    let ok_ev: WalletEventPayload = serde_json::from_str(
        r#"{"type":"orderTransactionSuccess","orderId":"99","orderHash":"0xaaaa","settlementId":"s2","timestamp":1734567890000,"isMaker":false,"details":{"marketId":5330286},"fill":{"executedSizeWei":"10000000000000000000","executedPriceWei":"400000000000000000","executedValueWei":"4000000000000000000"},"fee":{"amountWei":"50000000000000000","type":"COLLATERAL"}}"#,
    )
    .unwrap();
    let events = tracker.on_wallet_event(&ok_ev, 300).unwrap();
    assert_eq!(events.len(), 2);
    assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
    match &events[1].event {
        OrderEvent::Filled {
            quantity,
            price,
            fee_quote,
            liquidity,
            left_book,
            ..
        } => {
            assert!((*quantity - 10.0).abs() < 1e-9);
            assert!((*price - 0.40).abs() < 1e-9);
            assert!((*fee_quote - 0.05).abs() < 1e-9);
            assert_eq!(*liquidity, FillLiquidity::Aggressive);
            assert!(*left_book);
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    let rest_dup: RestActivity = serde_json::from_str(
        r#"{"name":"MATCH_SUCCESS","createdAt":"2026-12-20T00:00:01Z","transactionHash":"0xbatchtx","marketId":5330286,"orderId":"99","orderHash":"0xaaaa","amount":"10000000000000000000","price":"400000000000000000","fee":"50000000000000000"}"#,
    )
    .unwrap();
    assert!(tracker.reconcile_activity(&rest_dup, 400).unwrap().is_empty());
    assert!((tracker.session_net_fill_qty() - 10.0).abs() < 1e-9);

    let rest_ord2: RestActivity = serde_json::from_str(
        r#"{"name":"MATCH_SUCCESS","createdAt":"2026-12-20T00:00:01Z","transactionHash":"0xbatchtx","marketId":5330286,"orderId":"100","orderHash":"0xbbbb","amount":"5000000000000000000","price":"400000000000000000","fee":"0"}"#,
    )
    .unwrap();
    let ev2 = tracker.reconcile_activity(&rest_ord2, 401).unwrap();
    assert_eq!(ev2.len(), 2);
    assert!((tracker.session_net_fill_qty() - 15.0).abs() < 1e-9);
}

#[test]
fn order_not_accepted_after_rest_201_emits_expired_for_order_manager() {
    let mut tracker = PredictOrderTracker::new(5330286);
    let id = InternalOrderId::from("ord-po");
    tracker.register_pending(id.clone(), "0xcccc", Side::Buy, 0.50, 5.0);

    let resp: CreateOrderResponse = serde_json::from_str(
        r#"{"success":true,"data":{"orderId":"501","orderHash":"0xcccc"}}"#,
    )
    .unwrap();
    let acc = tracker.on_create_order_response(&id, &resp, 100);
    assert!(matches!(acc[0].event, OrderEvent::Accepted { .. }));

    let na: WalletEventPayload = serde_json::from_str(
        r#"{"type":"orderNotAccepted","orderId":"501","orderHash":"0xcccc","reason":"rejectedPostOnly","timestamp":1734567890000}"#,
    )
    .unwrap();
    let evs = tracker.on_wallet_event(&na, 200).unwrap();
    assert_eq!(evs.len(), 1);
    assert!(matches!(evs[0].event, OrderEvent::Expired { .. }));
}

#[test]
fn unknown_fill_triggers_fatal_error() {
    let mut tracker = PredictOrderTracker::new(5330286);
    let ev: WalletEventPayload = serde_json::from_str(
        r#"{"type":"orderTransactionSuccess","orderHash":"0xdeadbeef","settlementId":"s9","fill":{"executedSizeWei":"1000000000000000000","executedPriceWei":"500000000000000000"}}"#,
    )
    .unwrap();
    assert!(tracker.on_wallet_event(&ev, 500).is_err());
}

#[test]
fn reverse_rest_to_ws_dedup_and_distinct_tx_fills_work() {
    let mut tracker = PredictOrderTracker::new(5330286);
    let id = InternalOrderId::from("ord-rev");
    tracker.register_pending(id.clone(), "0x1111", Side::Buy, 0.50, 10.0);

    // 1. REST MATCH_SUCCESS arrives FIRST (txHash only, NO settlementId) for 4.0 shares.
    let rest1: RestActivity = serde_json::from_str(
        r#"{"name":"MATCH_SUCCESS","createdAt":"2026-12-20T00:00:01Z","transactionHash":"0xtx-1","marketId":5330286,"orderId":"77","orderHash":"0x1111","amount":"4000000000000000000","price":"500000000000000000","collateralAmount":"2000000000000000000","fee":"0"}"#,
    )
    .unwrap();
    let evs = tracker.reconcile_activity(&rest1, 100).unwrap();
    assert_eq!(evs.len(), 2);
    assert!((tracker.session_net_fill_qty() - 4.0).abs() < 1e-9);

    // 2. Late WS orderTransactionSuccess arrives with settlementId ONLY (NO txHash)
    // and price derived from executedValueWei with minor rounding -> must dedup!
    let ws_dup: WalletEventPayload = serde_json::from_str(
        r#"{"type":"orderTransactionSuccess","orderId":"77","orderHash":"0x1111","settlementId":"sid-1","timestamp":"2026-12-20T00:00:01Z","isMaker":true,"details":{"marketId":5330286},"fill":{"executedSizeWei":"4000000000000000000","executedPriceWei":"500000000000000005","executedValueWei":"2000000000000000000"},"fee":{"amountWei":"0","type":"COLLATERAL"}}"#,
    )
    .unwrap();
    assert!(tracker.on_wallet_event(&ws_dup, 200).unwrap().is_empty());
    assert!((tracker.session_net_fill_qty() - 4.0).abs() < 1e-9);

    // 3. Second distinct partial fill (same size & price, DIFFERENT txHash) arrives on WS -> MUST NOT dedup!
    let ws_second: WalletEventPayload = serde_json::from_str(
        r#"{"type":"orderTransactionSuccess","orderId":"77","orderHash":"0x1111","settlementId":"sid-2","transactionHash":"0xtx-2","timestamp":1734567895000,"isMaker":true,"details":{"marketId":5330286},"fill":{"executedSizeWei":"4000000000000000000","executedPriceWei":"500000000000000000","executedValueWei":"2000000000000000000"},"fee":{"amountWei":"0","type":"COLLATERAL"}}"#,
    )
    .unwrap();
    let evs2 = tracker.on_wallet_event(&ws_second, 300).unwrap();
    assert_eq!(evs2.len(), 1);
    assert!((tracker.session_net_fill_qty() - 8.0).abs() < 1e-9);
}

#[test]
fn shares_fee_inference_and_sell_net_position_accounting() {
    let mut tracker = PredictOrderTracker::new(5330286);
    let buy_ws = InternalOrderId::from("buy-ws");
    let buy_rest_shares = InternalOrderId::from("buy-rest-shares");
    let buy_rest_col = InternalOrderId::from("buy-rest-col");
    let sell_rest = InternalOrderId::from("sell-rest");
    tracker.register_pending(buy_ws.clone(), "0xaa01", Side::Buy, 0.50, 10.0);
    tracker.register_pending(buy_rest_shares.clone(), "0xaa02", Side::Buy, 0.50, 10.0);
    tracker.register_pending(buy_rest_col.clone(), "0xaa03", Side::Buy, 0.50, 10.0);
    tracker.register_pending(sell_rest.clone(), "0xaa04", Side::Sell, 0.50, 10.0);

    // 1. WS Buy with explicit SHARES fee = 0.2 shares at 0.50 -> fee_quote = 0.10, net += 9.8.
    let ws_ev: WalletEventPayload = serde_json::from_str(
        r#"{"type":"orderTransactionSuccess","orderHash":"0xaa01","settlementId":"s-ws","fill":{"executedSizeWei":"10000000000000000000","executedPriceWei":"500000000000000000"},"fee":{"amountWei":"200000000000000000","type":"SHARES"}}"#,
    )
    .unwrap();
    let evs = tracker.on_wallet_event(&ws_ev, 100).unwrap();
    match &evs[1].event {
        OrderEvent::Filled { fee_quote, .. } => assert!((*fee_quote - 0.10).abs() < 1e-9),
        other => panic!("expected Filled, got {other:?}"),
    }
    assert!((tracker.session_net_fill_qty() - 9.8).abs() < 1e-9);

    // 2. REST Buy with untyped fee wei and collateralAmount == amount * price -> inferred SHARES!
    let act_shares: RestActivity = serde_json::from_str(
        r#"{"name":"MATCH_SUCCESS","transactionHash":"0xtx-s","marketId":5330286,"orderHash":"0xaa02","amount":"10000000000000000000","price":"500000000000000000","collateralAmount":"5000000000000000000","fee":"200000000000000000"}"#,
    )
    .unwrap();
    let evs = tracker.reconcile_activity(&act_shares, 200).unwrap();
    match &evs[1].event {
        OrderEvent::Filled { fee_quote, .. } => assert!((*fee_quote - 0.10).abs() < 1e-9),
        other => panic!("expected Filled, got {other:?}"),
    }
    assert!((tracker.session_net_fill_qty() - 19.6).abs() < 1e-9);

    // 3. REST Buy with untyped fee wei and collateralAmount == amount * price + fee -> inferred COLLATERAL!
    let act_col: RestActivity = serde_json::from_str(
        r#"{"name":"MATCH_SUCCESS","transactionHash":"0xtx-c","marketId":5330286,"orderHash":"0xaa03","amount":"10000000000000000000","price":"500000000000000000","collateralAmount":"5200000000000000000","fee":"200000000000000000"}"#,
    )
    .unwrap();
    let evs = tracker.reconcile_activity(&act_col, 300).unwrap();
    match &evs[1].event {
        OrderEvent::Filled { fee_quote, .. } => assert!((*fee_quote - 0.20).abs() < 1e-9),
        other => panic!("expected Filled, got {other:?}"),
    }
    assert!((tracker.session_net_fill_qty() - 29.6).abs() < 1e-9);

    // 4. REST Sell with untyped fee wei -> always COLLATERAL, net shares -= 10.0.
    let act_sell: RestActivity = serde_json::from_str(
        r#"{"name":"MATCH_SUCCESS","transactionHash":"0xtx-sell","marketId":5330286,"orderHash":"0xaa04","amount":"10000000000000000000","price":"500000000000000000","collateralAmount":"4800000000000000000","fee":"200000000000000000"}"#,
    )
    .unwrap();
    let evs = tracker.reconcile_activity(&act_sell, 400).unwrap();
    match &evs[1].event {
        OrderEvent::Filled { fee_quote, .. } => assert!((*fee_quote - 0.20).abs() < 1e-9),
        other => panic!("expected Filled, got {other:?}"),
    }
    assert!((tracker.session_net_fill_qty() - 19.6).abs() < 1e-9);

    // 5. REST Buy with price OMITTED and collateralAmount == amount * limit_price + fee
    //    must infer COLLATERAL (not tautologically SHARES) and strip fee from fill price.
    let buy_no_price_col = InternalOrderId::from("buy-no-price-col");
    tracker.register_pending(buy_no_price_col.clone(), "0xaa05", Side::Buy, 0.50, 10.0);
    let act_no_price_col: RestActivity = serde_json::from_str(
        r#"{"name":"MATCH_SUCCESS","transactionHash":"0xtx-npc","marketId":5330286,"orderHash":"0xaa05","amount":"10000000000000000000","collateralAmount":"5200000000000000000","fee":"200000000000000000"}"#,
    )
    .unwrap();
    let evs = tracker.reconcile_activity(&act_no_price_col, 500).unwrap();
    match &evs[1].event {
        OrderEvent::Filled {
            price, fee_quote, ..
        } => {
            assert!((*price - 0.50).abs() < 1e-9, "got price {price}");
            assert!((*fee_quote - 0.20).abs() < 1e-9, "got fee_quote {fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }
    assert!((tracker.session_net_fill_qty() - 29.6).abs() < 1e-9);
}

#[test]
fn guardrails_reject_empty_activity_keys_rejected_order_fill_and_overfill() {
    let mut tracker = PredictOrderTracker::new(5330286);

    // Empty dedup identifiers on MATCH_SUCCESS must return Err (never silently drop).
    let no_keys: RestActivity = serde_json::from_str(
        r#"{"name":"MATCH_SUCCESS","marketId":5330286,"orderHash":"0xdead","amount":"1000000000000000000","price":"500000000000000000"}"#,
    )
    .unwrap();
    assert!(tracker.reconcile_activity(&no_keys, 100).is_err());

    // Rejected order receiving a fill must fail Fatal (never emit Accepted).
    let rej_id = InternalOrderId::from("ord-rej");
    tracker.register_pending(rej_id.clone(), "0xbeef01", Side::Buy, 0.50, 5.0);
    let rej_ev = tracker.on_create_order_rejected(&rej_id, RejectReason::InvalidOrder("bad".into()), 100);
    assert_eq!(rej_ev.len(), 1);
    let fill_on_rej: WalletEventPayload = serde_json::from_str(
        r#"{"type":"orderTransactionSuccess","orderHash":"0xbeef01","settlementId":"s-rej","fill":{"executedSizeWei":"1000000000000000000","executedPriceWei":"500000000000000000"}}"#,
    )
    .unwrap();
    assert!(tracker.on_wallet_event(&fill_on_rej, 200).is_err());

    // Overfill beyond order.quantity must fail Fatal.
    let ov_id = InternalOrderId::from("ord-over");
    tracker.register_pending(ov_id.clone(), "0xbeef02", Side::Buy, 0.50, 5.0);
    let over_ev: WalletEventPayload = serde_json::from_str(
        r#"{"type":"orderTransactionSuccess","orderHash":"0xbeef02","settlementId":"s-ov","fill":{"executedSizeWei":"6000000000000000000","executedPriceWei":"500000000000000000"}}"#,
    )
    .unwrap();
    assert!(tracker.on_wallet_event(&over_ev, 300).is_err());
}

#[test]
fn ws_parser_checks_system_event_malformed_wallet_event_and_redacts_multiple_tokens() {
    // Non-reconnect system event is Ignored (not SystemReconnect).
    let other_sys = parse_ws_frame(
        r#"{"type":"M","topic":"system","data":{"event":"maintenance_notice"}}"#,
    )
    .unwrap();
    assert!(matches!(other_sys, PredictWsFrame::Ignored));

    // Malformed predictWalletEvents frame returns Err (fail-fast).
    assert!(
        parse_ws_frame(r#"{"type":"M","topic":"predictWalletEvents/jwt","data":{"notType":123}}"#)
            .is_err()
    );

    // SubscribeResponse error redacts EVERY JWT / Bearer occurrence and truncates.
    let err_frame = parse_ws_frame(
        r#"{"type":"R","requestId":1,"success":false,"error":"denied predictWalletEvents/secret-tok-1 and predictWalletEvents/secret-tok-2 with Bearer my-jwt-3"}"#,
    )
    .unwrap();
    match err_frame {
        PredictWsFrame::SubscribeResponse {
            success: false,
            error: Some(msg),
            ..
        } => {
            assert!(!msg.contains("secret-tok-1"), "{msg}");
            assert!(!msg.contains("secret-tok-2"), "{msg}");
            assert!(!msg.contains("my-jwt-3"), "{msg}");
            assert!(msg.contains("predictWalletEvents/[REDACTED]"), "{msg}");
        }
        other => panic!("expected SubscribeResponse, got {other:?}"),
    }

    // on_create_order_response omitting orderId must NOT pollute venue_order_id with order_hash.
    let mut tracker = PredictOrderTracker::new(5330286);
    let id = InternalOrderId::from("ord-no-vid");
    tracker.register_pending(id.clone(), "0xabcd1234", Side::Buy, 0.50, 5.0);
    let resp: CreateOrderResponse =
        serde_json::from_str(r#"{"success":true,"data":{"orderHash":"0xabcd1234"}}"#).unwrap();
    let acc = tracker.on_create_order_response(&id, &resp, 100);
    assert!(matches!(acc[0].event, OrderEvent::Accepted { .. }));
    assert_eq!(tracker.open_venue_id_for(&id), None);
    assert_eq!(tracker.open_order_hash_for(&id).as_deref(), Some("0xabcd1234"));
}
