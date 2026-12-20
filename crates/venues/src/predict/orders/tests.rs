use super::*;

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
