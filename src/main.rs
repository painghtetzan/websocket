use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::IntoResponse,
    routing::get,
    Router,
};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::env;
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tokio::sync::mpsc;

#[cfg(test)]
mod test;

// ---------- THE PROTOCOL ----------

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ClientMessage {
    Subscribe { ticker: String },
    Unsubscribe { ticker: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[serde(rename_all_fields = "camelCase")]
enum ServerMessage {
    Subscribed { ticker: String },
    Unsubscribed { ticker: String },
    PriceUpdate {
        ticker: String,
        name: String,
        ticker_type: String,
        price: f64,
        change: Option<f64>,
        change_pct: Option<f64>,
        updated_at: u64,
        volume: Option<f64>,
        avg_volume: Option<f64>,
        market_cap: Option<f64>,
        turnover: Option<f64>,
        turnover_rate: Option<f64>,
        pe_ratio: Option<f64>,
        eps: Option<f64>,
        total_shares: Option<f64>,
        float_shares: Option<f64>,
        all_time_high: f64,
        all_time_low: f64,
    },
    Error { code: String, message: String },
}

fn ticker_name(symbol: &str) -> Option<&'static str> {
    match symbol {
        "BTC" => Some("Bitcoin"),
        "ETH" => Some("Ethereum"),
        "SOL" => Some("Solana"),
        "BNB" => Some("BNB"),
        "XRP" => Some("XRP"),
        "ADA" => Some("Cardano"),
        "DOGE" => Some("Dogecoin"),
        "AVAX" => Some("Avalanche"),
        "SHIB" => Some("Shiba Inu"),
        "DOT" => Some("Polkadot"),
        "LINK" => Some("Chainlink"),
        "NEAR" => Some("NEAR Protocol"),
        "MATIC" => Some("Polygon"),
        "UNI" => Some("Uniswap"),
        "LTC" => Some("Litecoin"),
        "BCH" => Some("Bitcoin Cash"),
        "APT" => Some("Aptos"),
        "ICP" => Some("Internet Computer"),
        "SUI" => Some("Sui"),
        "FET" => Some("Artificial Superintelligence Alliance"),
        "RENDER" => Some("Render"),
        "IMX" => Some("Immutable"),
        "ATOM" => Some("Cosmos"),
        "ETC" => Some("Ethereum Classic"),
        "FTM" => Some("Fantom"),
        "XLM" => Some("Stellar"),
        "GRT" => Some("The Graph"),
        "INJ" => Some("Injective"),
        "ARB" => Some("Arbitrum"),
        "OP" => Some("Optimism"),
        "LDO" => Some("Lido DAO"),
        "FIL" => Some("Filecoin"),
        "HBAR" => Some("Hedera"),
        "VET" => Some("VeChain"),
        "MKR" => Some("Maker"),
        "AAVE" => Some("Aave"),
        "ALGO" => Some("Algorand"),
        "SNX" => Some("Synthetix"),
        "THETA" => Some("Theta Network"),
        "EGLD" => Some("MultiversX"),
        "AXS" => Some("Axie Infinity"),
        "SAND" => Some("The Sandbox"),
        "CRV" => Some("Curve DAO"),
        "MANA" => Some("Decentraland"),
        "KLAY" => Some("Kaia"),
        "GALA" => Some("Gala"),
        "CHZ" => Some("Chiliz"),
        "ENJ" => Some("Enjin Coin"),
        "ZIL" => Some("Zilliqa"),
        "AAPL" => Some("Apple Inc."),
        "NVDA" => Some("NVIDIA Corporation"),
        "MSFT" => Some("Microsoft Corporation"),
        "TSLA" => Some("Tesla, Inc."),
        "AMZN" => Some("Amazon.com, Inc."),
        "GOOGL" => Some("Alphabet Inc."),
        "META" => Some("Meta Platforms, Inc."),
        "NFLX" => Some("Netflix, Inc."),
        "AMD" => Some("Advanced Micro Devices, Inc."),
        "INTC" => Some("Intel Corporation"),
        "PLTR" => Some("Palantir Technologies Inc."),
        "COIN" => Some("Coinbase Global, Inc."),
        "JPM" => Some("JPMorgan Chase & Co."),
        "V" => Some("Visa Inc."),
        "MA" => Some("Mastercard Incorporated"),
        "DIS" => Some("The Walt Disney Company"),
        "BA" => Some("The Boeing Company"),
        "PYPL" => Some("PayPal Holdings, Inc."),
        "SQ" => Some("Block, Inc."),
        "ROKU" => Some("Roku, Inc."),
        "SHOP" => Some("Shopify Inc."),
        "SNAP" => Some("Snap Inc."),
        "UBER" => Some("Uber Technologies, Inc."),
        "LYFT" => Some("Lyft, Inc."),
        "ABNB" => Some("Airbnb, Inc."),
        "DASH" => Some("DoorDash, Inc."),
        "PINS" => Some("Pinterest, Inc."),
        "IBM" => Some("International Business Machines Corporation"),
        "ORCL" => Some("Oracle Corporation"),
        "CRM" => Some("Salesforce, Inc."),
        "ADBE" => Some("Adobe Inc."),
        "QCOM" => Some("QUALCOMM Incorporated"),
        "CSCO" => Some("Cisco Systems, Inc."),
        "PEP" => Some("PepsiCo, Inc."),
        "KO" => Some("The Coca-Cola Company"),
        "WMT" => Some("Walmart Inc."),
        "T" => Some("AT&T Inc."),
        "VZ" => Some("Verizon Communications Inc."),
        "XOM" => Some("Exxon Mobil Corporation"),
        "CVX" => Some("Chevron Corporation"),
        "NKE" => Some("NIKE, Inc."),
        "MCD" => Some("McDonald's Corporation"),
        "SBUX" => Some("Starbucks Corporation"),
        "GE" => Some("GE Aerospace"),
        "CAT" => Some("Caterpillar Inc."),
        "JNJ" => Some("Johnson & Johnson"),
        "PFE" => Some("Pfizer Inc."),
        "AXP" => Some("American Express Company"),
        "SPY" => Some("SPDR S&P 500 ETF Trust"),
        "QQQ" => Some("Invesco QQQ Trust"),
        _ => None,
    }
}

// ---------- THE REGISTRY ----------

type ConnId = u64;

struct Registry {
    // "BTC" -> connections watching BTC
    by_ticker: HashMap<String, HashSet<ConnId>>,
    // connection -> tickers it watches
    by_conn: HashMap<ConnId, HashSet<String>>,
    // connection -> entrance of its outgoing queue
    senders: HashMap<ConnId, mpsc::Sender<ServerMessage>>,
}

impl Registry {
    fn new() -> Self {
        Registry {
            by_ticker: HashMap::new(),
            by_conn: HashMap::new(),
            senders: HashMap::new(),
        }
    }

    pub fn get_active_subscribers(&self) -> Vec<String> {
        self.by_ticker
            .iter()
            .filter(|(_, clients)| !clients.is_empty())
            .map(|(ticker, _)| ticker.clone())
            .collect()
    }

    fn add_connection(&mut self, id: ConnId, tx: mpsc::Sender<ServerMessage>) {
        self.senders.insert(id, tx);
        self.by_conn.insert(id, HashSet::new());
        tracing::info!("connections open: {}", self.senders.len());
    }

    fn subscribe(&mut self, id: ConnId, ticker: &str) {
        self.by_ticker
            .entry(ticker.to_string())
            .or_default()
            .insert(id);
        self.by_conn
            .entry(id)
            .or_default()
            .insert(ticker.to_string());
    }

    fn unsubscribe(&mut self, id: ConnId, ticker: &str) {
        self.remove_from_ticker(id, ticker);
        if let Some(tickers) = self.by_conn.get_mut(&id) {
            tickers.remove(ticker);
        }
    }

    fn remove_connection(&mut self, id: ConnId) {
        if let Some(tickers) = self.by_conn.remove(&id) {
            for ticker in tickers {
                self.remove_from_ticker(id, &ticker);
            }
        }
        self.senders.remove(&id);
        tracing::info!("connections open: {}", self.senders.len());
    }

    fn remove_from_ticker(&mut self, id: ConnId, ticker: &str) {
        if let Some(conns) = self.by_ticker.get_mut(ticker) {
            conns.remove(&id);
            if conns.is_empty() {
                self.by_ticker.remove(ticker);
            }
        }
    }

    fn publish(&self, ticker: &str, msg: ServerMessage) {
        if let Some(conns) = self.by_ticker.get(ticker) {
            for id in conns {
                if let Some(tx) = self.senders.get(id) {
                    // try_send never waits; if a queue is full, the message is dropped.
                    let _ = tx.try_send(msg.clone());
                }
            }
        }
    }
}

struct AppState {
    registry: Mutex<Registry>,
    next_id: AtomicU64,
}

// ---------- BINANCE CRYPTO FEED (@aggTrade + @ticker hybrid) ----------

#[derive(Deserialize)]
#[serde(tag = "e")]
enum BinanceEvent {
    #[serde(rename = "24hrTicker")]
    Ticker {
        s: String, // Symbol, e.g., "BTCUSDT"
        c: String, // Last price
        p: String, // 24h price change
        #[serde(rename = "P")]
        change_percent: String,
        v: String, // Base-asset volume
        q: String, // Quote-asset volume (turnover)
    },
    #[serde(rename = "aggTrade")]
    AggTrade {
        s: String, // Symbol, e.g., "BTCUSDT"
        p: String, // Trade price
        #[serde(rename = "T")]
        trade_time: u64, // Unix timestamp (ms)
    },
}

#[derive(Clone, Copy, Default)]
struct CachedCryptoStats {
    change: f64,
    change_pct: f64,
    volume: f64,
    turnover: f64,
}

fn spawn_binance_feed(state: Arc<AppState>) {
    tokio::spawn(async move {
        tracing::info!("spawn_binance_feed task spawned successfully!");
        let url = "wss://stream.binance.com:9443/ws";

        let mut price_stats: HashMap<String, (f64, f64)> = HashMap::new();
        let mut stats_cache: HashMap<String, CachedCryptoStats> = HashMap::new();

        let symbols = [
            "btcusdt", "ethusdt", "solusdt", "bnbusdt", "xrpusdt",
            "adausdt", "dogeusdt", "avaxusdt", "shibusdt", "dotusdt",
            "linkusdt", "nearusdt", "maticusdt", "uniusdt", "ltcusdt",
            "bchusdt", "aptusdt", "icpusdt", "suiusdt", "fetusdt",
            "renderusdt", "imxusdt", "atomusdt", "etcusdt", "ftmusdt",
            "xlmusdt", "grtusdt", "injusdt", "arbusdt", "opusdt",
            "ldousdt", "filusdt", "hbarusdt", "vetusdt", "mkrusdt",
            "aaveusdt", "algousdt", "snxusdt", "thetausdt", "egldusdt",
            "axsusdt", "sandusdt", "crvusdt", "manausdt", "klayusdt",
            "galausdt", "chzusdt", "enjusdt", "zilusdt",
        ];

        loop {
            tracing::info!("Connecting to Binance upstream feed...");

            match tokio_tungstenite::connect_async(url).await {
                Ok((mut ws_stream, _)) => {
                    tracing::info!("Connected to Binance upstream!");

                    // Subscribe to BOTH @aggTrade (instant price) and @ticker (24h stats)
                    let mut params = Vec::with_capacity(symbols.len() * 2);
                    for s in &symbols {
                        params.push(format!("{s}@aggTrade"));
                        params.push(format!("{s}@ticker"));
                    }

                    let subscribe_payload = serde_json::json!({
                        "method": "SUBSCRIBE",
                        "params": params,
                        "id": 1
                    });

                    if let Ok(json_string) = serde_json::to_string(&subscribe_payload) {
                        if ws_stream
                            .send(tokio_tungstenite::tungstenite::Message::Text(
                                json_string.into(),
                            ))
                            .await
                            .is_err()
                        {
                            tracing::error!("Failed to send subscription payload to Binance");
                            continue;
                        }
                        tracing::info!(
                            "Subscribed to {} symbols ({} streams) on Binance!",
                            symbols.len(),
                            params.len()
                        );
                    }

                    while let Some(msg) = ws_stream.next().await {
                        let Ok(tokio_tungstenite::tungstenite::Message::Text(text)) = msg else {
                            continue;
                        };
                        let Ok(event) = serde_json::from_str::<BinanceEvent>(&text) else {
                            continue;
                        };

                        match event {
                            BinanceEvent::Ticker {
                                s,
                                c,
                                p,
                                change_percent,
                                v,
                                q,
                            } => {
                                let (
                                    Ok(price),
                                    Ok(change),
                                    Ok(change_pct),
                                    Ok(volume),
                                    Ok(turnover),
                                ) = (
                                    c.parse::<f64>(),
                                    p.parse::<f64>(),
                                    change_percent.parse::<f64>(),
                                    v.parse::<f64>(),
                                    q.parse::<f64>(),
                                )
                                else {
                                    continue;
                                };

                                if price <= 0.0 || !price.is_finite() {
                                    continue;
                                }

                                let symbol_upper = s.to_uppercase();
                                let Some(ticker) = symbol_upper.strip_suffix("USDT") else {
                                    continue;
                                };
                                let Some(name) = ticker_name(ticker) else {
                                    continue;
                                };

                                // Update cached 24h stats for @aggTrade to reuse
                                stats_cache.insert(
                                    ticker.to_string(),
                                    CachedCryptoStats {
                                        change,
                                        change_pct,
                                        volume,
                                        turnover,
                                    },
                                );

                                let entry = price_stats
                                    .entry(ticker.to_string())
                                    .or_insert((price, price));
                                if price > entry.0 {
                                    entry.0 = price;
                                }
                                if price < entry.1 {
                                    entry.1 = price;
                                }
                                let (ath, atl) = *entry;

                                let now = SystemTime::now()
                                    .duration_since(UNIX_EPOCH)
                                    .unwrap()
                                    .as_secs();

                                let msg = ServerMessage::PriceUpdate {
                                    ticker: ticker.to_string(),
                                    name: name.to_string(),
                                    ticker_type: "crypto".to_string(),
                                    price,
                                    change: Some(change),
                                    change_pct: Some(change_pct),
                                    updated_at: now,
                                    volume: Some(volume),
                                    avg_volume: None,
                                    market_cap: None,
                                    turnover: Some(turnover),
                                    turnover_rate: None,
                                    pe_ratio: None,
                                    eps: None,
                                    total_shares: None,
                                    float_shares: None,
                                    all_time_high: ath,
                                    all_time_low: atl,
                                };

                                state.registry.lock().unwrap().publish(ticker, msg);
                            }

                            BinanceEvent::AggTrade { s, p, trade_time } => {
                                let Ok(price) = p.parse::<f64>() else {
                                    continue;
                                };
                                if price <= 0.0 || !price.is_finite() {
                                    continue;
                                }

                                let symbol_upper = s.to_uppercase();
                                let Some(ticker) = symbol_upper.strip_suffix("USDT") else {
                                    continue;
                                };
                                let Some(name) = ticker_name(ticker) else {
                                    continue;
                                };

                                let entry = price_stats
                                    .entry(ticker.to_string())
                                    .or_insert((price, price));
                                if price > entry.0 {
                                    entry.0 = price;
                                }
                                if price < entry.1 {
                                    entry.1 = price;
                                }
                                let (ath, atl) = *entry;

                                let cached = stats_cache.get(ticker).copied();

                                let msg = ServerMessage::PriceUpdate {
                                    ticker: ticker.to_string(),
                                    name: name.to_string(),
                                    ticker_type: "crypto".to_string(),
                                    price,
                                    change: cached.map(|st| st.change),
                                    change_pct: cached.map(|st| st.change_pct),
                                    updated_at: trade_time / 1000,
                                    volume: cached.map(|st| st.volume),
                                    avg_volume: None,
                                    market_cap: None,
                                    turnover: cached.map(|st| st.turnover),
                                    turnover_rate: None,
                                    pe_ratio: None,
                                    eps: None,
                                    total_shares: None,
                                    float_shares: None,
                                    all_time_high: ath,
                                    all_time_low: atl,
                                };

                                state.registry.lock().unwrap().publish(ticker, msg);
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("Binance connection failed: {e}. Retrying in 5 seconds...");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    });
}

// ---------- FINNHUB STOCK FEED ----------

#[derive(Debug, Deserialize, Clone, Default)]
pub struct MetricDetails {
    #[serde(rename = "marketCapitalization")]
    pub market_capitalization: Option<f64>,

    #[serde(rename = "peBasicExclExtraTTM")]
    pub pe_basic_ex_extra_ttm: Option<f64>,

    #[serde(rename = "epsTTM")]
    pub eps_ttm: Option<f64>,

    #[serde(rename = "shareOutstanding")]
    pub share_outstanding: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub struct FinnhubMetricResponse {
    pub metric: MetricDetails,
}

#[derive(Deserialize)]
struct FinnhubQuoteResponse {
    #[serde(rename = "c")]
    c: f64, // Current / last close price
    #[serde(rename = "pc")]
    pc: Option<f64>, // Previous close
    #[serde(rename = "d")]
    change: Option<f64>,
    #[serde(rename = "dp")]
    change_pct: Option<f64>,
}

#[derive(Deserialize)]
struct FinnhubWsMessage {
    #[serde(rename = "type")]
    msg_type: String,
    data: Option<Vec<FinnhubTrade>>,
}

#[derive(Deserialize)]
struct FinnhubTrade {
    s: String, // Symbol (e.g. "AAPL")
    p: f64,    // Last trade price
    v: f64,    // Volume
    t: u64,    // Unix timestamp (ms)
}

#[derive(Clone, Default)]
struct CachedStockInfo {
    prev_close: Option<f64>,
    metrics: MetricDetails,
}

pub fn spawn_finnhub_stock_feed(state: Arc<AppState>, api_key: String) {
    let master_symbols: Vec<&'static str> = vec![
        "AAPL", "NVDA", "MSFT", "TSLA", "AMZN", "GOOGL", "META", "NFLX", "AMD", "INTC",
        "PLTR", "COIN", "JPM", "V", "MA", "DIS", "BA", "PYPL", "SQ", "ROKU",
        "SHOP", "SNAP", "UBER", "LYFT", "ABNB", "DASH", "PINS", "IBM", "ORCL", "CRM",
        "ADBE", "QCOM", "CSCO", "PEP", "KO", "WMT", "T", "VZ", "XOM", "CVX",
        "NKE", "MCD", "SBUX", "GE", "CAT", "JNJ", "PFE", "AXP", "SPY", "QQQ",
    ];

    let stock_cache: Arc<Mutex<HashMap<String, CachedStockInfo>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let price_history: Arc<Mutex<HashMap<String, (f64, f64)>>> =
        Arc::new(Mutex::new(HashMap::new()));

    // Task 1: One-time REST bootstrap per active ticker (fetches prev_close, initial price, & fundamentals)
    {
        let state = state.clone();
        let api_key = api_key.clone();
        let stock_cache = stock_cache.clone();
        let price_history = price_history.clone();
        let master_set: HashSet<&'static str> = master_symbols.iter().copied().collect();

        tokio::spawn(async move {
            let client = Client::new();
            loop {
                let active_subs = {
                    let registry = state.registry.lock().unwrap();
                    registry.get_active_subscribers()
                };

                let uncached: Vec<String> = active_subs
                    .into_iter()
                    .filter(|s| master_set.contains(s.as_str()))
                    .filter(|s| !stock_cache.lock().unwrap().contains_key(s))
                    .collect();

                if uncached.is_empty() {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }

                for symbol in uncached {
                    let Some(name) = ticker_name(&symbol) else {
                        continue;
                    };

                    // 1. Fetch fundamentals once
                    let metric_url = format!(
                        "https://finnhub.io/api/v1/stock/metric?symbol={}&metric=all&token={}",
                        symbol, api_key
                    );
                    let metrics = match client.get(&metric_url).send().await {
                        Ok(resp) => resp
                            .json::<FinnhubMetricResponse>()
                            .await
                            .map(|r| r.metric)
                            .unwrap_or_default(),
                        Err(_) => MetricDetails::default(),
                    };

                    // 2. Fetch initial quote once (gives last close when US markets are closed + prev_close)
                    let quote_url = format!(
                        "https://finnhub.io/api/v1/quote?symbol={}&token={}",
                        symbol, api_key
                    );
                    let mut prev_close = None;

                    if let Ok(resp) = client.get(&quote_url).send().await {
                        if let Ok(quote) = resp.json::<FinnhubQuoteResponse>().await {
                            prev_close = quote.pc;
                            if quote.c > 0.0 {
                                let (ath, atl) = {
                                    let mut hist = price_history.lock().unwrap();
                                    let entry = hist
                                        .entry(symbol.clone())
                                        .or_insert((quote.c, quote.c));
                                    if quote.c > entry.0 {
                                        entry.0 = quote.c;
                                    }
                                    if quote.c < entry.1 {
                                        entry.1 = quote.c;
                                    }
                                    *entry
                                };

                                let now = SystemTime::now()
                                    .duration_since(UNIX_EPOCH)
                                    .unwrap()
                                    .as_secs();

                                let msg = ServerMessage::PriceUpdate {
                                    ticker: symbol.clone(),
                                    name: name.to_string(),
                                    ticker_type: "stock".to_string(),
                                    price: quote.c,
                                    change: quote.change,
                                    change_pct: quote.change_pct,
                                    updated_at: now,
                                    volume: None,
                                    avg_volume: None,
                                    market_cap: metrics.market_capitalization,
                                    turnover: None,
                                    turnover_rate: None,
                                    pe_ratio: metrics.pe_basic_ex_extra_ttm,
                                    eps: metrics.eps_ttm,
                                    total_shares: metrics.share_outstanding,
                                    float_shares: None,
                                    all_time_high: ath,
                                    all_time_low: atl,
                                };
                                state.registry.lock().unwrap().publish(&symbol, msg);
                            }
                        }
                    }

                    stock_cache
                        .lock()
                        .unwrap()
                        .insert(symbol.clone(), CachedStockInfo { prev_close, metrics });
                    tracing::info!("Bootstrapped Finnhub quote & metrics for {symbol}");

                    // Stay well under 60 req/min during initial burst
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
        });
    }

    // Task 2: Real-time Finnhub WebSocket stream (50 tickers, 0 polling)
    tokio::spawn(async move {
        let url = format!("wss://ws.finnhub.io/?token={}", api_key);

        loop {
            tracing::info!("Connecting to Finnhub upstream WebSocket...");
            match tokio_tungstenite::connect_async(&url).await {
                Ok((mut ws_stream, _)) => {
                    tracing::info!("Connected to Finnhub WebSocket!");

                    for symbol in &master_symbols {
                        let sub = serde_json::json!({
                            "type": "subscribe",
                            "symbol": symbol,
                        });
                        if ws_stream
                            .send(tokio_tungstenite::tungstenite::Message::Text(
                                sub.to_string().into(),
                            ))
                            .await
                            .is_err()
                        {
                            tracing::error!("Failed to subscribe to {symbol} on Finnhub WS");
                            break;
                        }
                    }
                    tracing::info!(
                        "Subscribed to {} stock tickers on Finnhub WS",
                        master_symbols.len()
                    );

                    while let Some(msg) = ws_stream.next().await {
                        let Ok(tokio_tungstenite::tungstenite::Message::Text(text)) = msg else {
                            continue;
                        };
                        let Ok(ws_msg) = serde_json::from_str::<FinnhubWsMessage>(&text) else {
                            continue;
                        };
                        if ws_msg.msg_type != "trade" {
                            continue;
                        }
                        let Some(trades) = ws_msg.data else {
                            continue;
                        };

                        for trade in trades {
                            if trade.p <= 0.0 || !trade.p.is_finite() {
                                continue;
                            }
                            let Some(name) = ticker_name(&trade.s) else {
                                continue;
                            };

                            let cached = stock_cache.lock().unwrap().get(&trade.s).cloned();
                            let (change, change_pct, metrics) = match cached {
                                Some(info) => {
                                    let (chg, chg_pct) = match info.prev_close {
                                        Some(pc) if pc > 0.0 => {
                                            let diff = trade.p - pc;
                                            (Some(diff), Some((diff / pc) * 100.0))
                                        }
                                        _ => (None, None),
                                    };
                                    (chg, chg_pct, info.metrics)
                                }
                                None => (None, None, MetricDetails::default()),
                            };

                            let (ath, atl) = {
                                let mut hist = price_history.lock().unwrap();
                                let entry = hist
                                    .entry(trade.s.clone())
                                    .or_insert((trade.p, trade.p));
                                if trade.p > entry.0 {
                                    entry.0 = trade.p;
                                }
                                if trade.p < entry.1 {
                                    entry.1 = trade.p;
                                }
                                *entry
                            };

                            let msg = ServerMessage::PriceUpdate {
                                ticker: trade.s.clone(),
                                name: name.to_string(),
                                ticker_type: "stock".to_string(),
                                price: trade.p,
                                change,
                                change_pct,
                                updated_at: trade.t / 1000,
                                volume: Some(trade.v),
                                avg_volume: None,
                                market_cap: metrics.market_capitalization,
                                turnover: None,
                                turnover_rate: None,
                                pe_ratio: metrics.pe_basic_ex_extra_ttm,
                                eps: metrics.eps_ttm,
                                total_shares: metrics.share_outstanding,
                                float_shares: None,
                                all_time_high: ath,
                                all_time_low: atl,
                            };

                            state.registry.lock().unwrap().publish(&trade.s, msg);
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("Finnhub WS failed: {e}. Retrying in 5s...");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    });
}

// ---------- SERVER ----------

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();
    dotenvy::dotenv().ok();

    let state = Arc::new(AppState {
        registry: Mutex::new(Registry::new()),
        next_id: AtomicU64::new(1),
    });

    let finnhub_key =
        env::var("Finnhubapi").expect("Finnhubapi environment variable not set in .env!");
    tracing::info!("Loaded Finnhub API key of length: {}", finnhub_key.len());

    spawn_binance_feed(state.clone());
    spawn_finnhub_stock_feed(state.clone(), finnhub_key);

    let app = Router::new().route("/ws", get(ws_handler)).with_state(state);

    let port = env::var("PORT").unwrap_or_else(|_| "3000".to_string());
    let addr = format!("127.0.0.1:{port}");
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    tracing::info!("listening on ws://{addr}/ws");
    axum::serve(listener, app).await.unwrap();
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

fn handle_client_message(
    parsed: Result<ClientMessage, String>,
    id: ConnId,
    state: &AppState,
) -> ServerMessage {
    match parsed {
        Ok(ClientMessage::Subscribe { ticker }) => {
            let ticker = ticker.to_uppercase();
            state.registry.lock().unwrap().subscribe(id, &ticker);
            tracing::info!("conn {id} subscribed to {ticker}");
            ServerMessage::Subscribed { ticker }
        }
        Ok(ClientMessage::Unsubscribe { ticker }) => {
            let ticker = ticker.to_uppercase();
            state.registry.lock().unwrap().unsubscribe(id, &ticker);
            tracing::info!("conn {id} unsubscribed from {ticker}");
            ServerMessage::Unsubscribed { ticker }
        }
        Err(e) => {
            tracing::warn!("conn {id} sent a bad message: {e}");
            ServerMessage::Error {
                code: "invalid_message".into(),
                message: "could not understand your message".into(),
            }
        }
    }
}

async fn handle_socket(socket: WebSocket, state: Arc<AppState>) {
    let id = state.next_id.fetch_add(1, Ordering::Relaxed);
    tracing::info!("conn {id} connected");

    let (mut ws_sender, mut ws_receiver) = socket.split();
    let (tx, mut rx) = mpsc::channel::<ServerMessage>(256);

    state.registry.lock().unwrap().add_connection(id, tx.clone());

    let writer = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            let Ok(bytes) = rmp_serde::to_vec_named(&msg) else {
                continue;
            };
            if ws_sender.send(Message::Binary(bytes.into())).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(msg)) = ws_receiver.next().await {
        let parsed = match msg {
            Message::Text(text) => {
                serde_json::from_str::<ClientMessage>(&text).map_err(|e| e.to_string())
            }
            Message::Binary(data) => {
                rmp_serde::from_slice::<ClientMessage>(&data).map_err(|e| e.to_string())
            }
            Message::Close(_) => break,
            _ => continue,
        };

        let reply = handle_client_message(parsed, id, &state);
        let _ = tx.try_send(reply);
    }

    state.registry.lock().unwrap().remove_connection(id);
    writer.abort();
    tracing::info!("conn {id} disconnected");
}