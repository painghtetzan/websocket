use super::*;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMsg};

// Starts a real server on a free port and returns its address.
async fn start_test_server() -> String {
    let state = Arc::new(AppState {
        registry: Mutex::new(Registry::new()),
        next_id: AtomicU64::new(1),
    });
    spawn_fake_prices(state.clone());

    let app = Router::new().route("/ws", get(ws_handler)).with_state(state);

    // Port 0 means "operating system, pick any free port for me".
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    format!("ws://{addr}/ws")
}

// Waits for the next message from the server and decodes it.
// Gives up after 3 seconds so a broken test can't hang forever.
async fn next_msg<S>(ws: &mut S) -> ServerMessage
where
    S: futures_util::Stream<Item = Result<WsMsg, tokio_tungstenite::tungstenite::Error>>
        + Unpin,
{
    loop {
        let item = tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("timed out waiting for the server")
            .expect("connection closed")
            .expect("websocket error");

        if let WsMsg::Binary(data) = item {
            return rmp_serde::from_slice(&data).expect("could not decode reply");
        }
    }
}

#[tokio::test]
async fn subscribe_gets_confirmation_then_prices() {
    let url = start_test_server().await;
    let (mut ws, _) = connect_async(url.as_str()).await.unwrap();

    ws.send(WsMsg::Text(
        r#"{"type":"subscribe","ticker":"btc"}"#.into(),
    ))
    .await
    .unwrap();

    let first = next_msg(&mut ws).await;
    assert!(matches!(first, ServerMessage::Subscribed { ref ticker } if ticker == "BTC"));

    let second = next_msg(&mut ws).await;
    assert!(matches!(second, ServerMessage::PriceUpdate { ref ticker, .. } if ticker == "BTC"));

    let payload = serde_json::to_value(second).unwrap();
    assert_eq!(payload["type"], "price_update");
    assert_eq!(payload["ticker"], "BTC");
    assert_eq!(payload["name"], "Bitcoin");
    for field in [
        "name",
        "price",
        "change",
        "changePct",
        "updatedAt",
        "volume",
        "avgVolume",
        "marketCap",
        "turnover",
        "turnoverRate",
        "peRatio",
        "eps",
        "totalShares",
        "floatShares",
        "allTimeHigh",
        "allTimeLow",
    ] {
        assert!(payload.get(field).is_some(), "missing field {field}");
    }
    assert!(payload["volume"].is_null());
    assert!(payload["avgVolume"].is_null());
    assert!(payload["peRatio"].is_null());
    assert!(payload["eps"].is_null());
    assert!(payload["floatShares"].is_null());

    ws.send(WsMsg::Text(
        r#"{"type":"subscribe","ticker":"aapl"}"#.into(),
    ))
    .await
    .unwrap();
    assert!(matches!(
        next_msg(&mut ws).await,
        ServerMessage::Subscribed { ref ticker } if ticker == "AAPL"
    ));

    let stock_update = loop {
        let message = next_msg(&mut ws).await;
        if matches!(&message, ServerMessage::PriceUpdate { ticker, .. } if ticker == "AAPL") {
            break message;
        }
    };
    let stock_payload = serde_json::to_value(stock_update).unwrap();
    assert_eq!(stock_payload["name"], "Apple Inc.");
}

#[tokio::test]
async fn bad_message_returns_error() {
    let url = start_test_server().await;
    let (mut ws, _) = connect_async(url.as_str()).await.unwrap();

    ws.send(WsMsg::Text(r#"{"type":"nonsense"}"#.into()))
        .await
        .unwrap();

    let reply = next_msg(&mut ws).await;
    assert!(matches!(reply, ServerMessage::Error { ref code, .. } if code == "invalid_message"));
}

#[tokio::test]
async fn client_only_receives_tickers_it_subscribed_to() {
    let url = start_test_server().await;
    let (mut ws, _) = connect_async(url.as_str()).await.unwrap();

    ws.send(WsMsg::Text(
        r#"{"type":"subscribe","ticker":"eth"}"#.into(),
    ))
    .await
    .unwrap();

    // Skip the "subscribed" reply, then check the next several messages.
    let _ = next_msg(&mut ws).await;
    for _ in 0..3 {
        match next_msg(&mut ws).await {
            ServerMessage::PriceUpdate { ticker, .. } => assert_eq!(ticker, "ETH"),
            other => panic!("unexpected message: {other:?}"),
        }
    }
}