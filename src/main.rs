use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::IntoResponse,
    routing::get,
    Router,
};
use reqwest::Client;
use futures_util::{SinkExt, StreamExt};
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
        ticker_type:String,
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
        total_shares:  Option<f64>,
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

    // A client connected.
    fn add_connection(&mut self, id: ConnId, tx: mpsc::Sender<ServerMessage>) {
        self.senders.insert(id, tx);
        self.by_conn.insert(id, HashSet::new());
        tracing::info!("connections open: {}", self.senders.len());
    }

    // A client wants a ticker.
    fn subscribe(&mut self, id: ConnId, ticker: &str) {
        self.by_ticker.entry(ticker.to_string()).or_default().insert(id);
        self.by_conn.entry(id).or_default().insert(ticker.to_string());
    }

    // A client no longer wants a ticker.
    fn unsubscribe(&mut self, id: ConnId, ticker: &str) {
        self.remove_from_ticker(id, ticker);
        if let Some(tickers) = self.by_conn.get_mut(&id) {
            tickers.remove(ticker);
        }
    }

    // A client left: erase everything about it.
    fn remove_connection(&mut self, id: ConnId) {
        if let Some(tickers) = self.by_conn.remove(&id) {
            for ticker in tickers {
                self.remove_from_ticker(id, &ticker);
            }
        }
        self.senders.remove(&id);
        tracing::info!("connections open: {}", self.senders.len());
    }

    // Removes one connection from one ticker's list; deletes the list if empty.
    fn remove_from_ticker(&mut self, id: ConnId, ticker: &str) {
        if let Some(conns) = self.by_ticker.get_mut(ticker) {
            conns.remove(&id);
            if conns.is_empty() {
                self.by_ticker.remove(ticker);
            }
        }
    }

    // A price arrived: put it in the queue of everyone watching this ticker.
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

// Everything shared by all connections.
struct AppState {
    registry: Mutex<Registry>,
    next_id: AtomicU64,
}

// ---------- FAKE PRICE FEED (replaced by the real fetcher later) ----------


fn spawn_binance_feed(state: Arc<AppState>) {
    tokio::spawn(async move {
        tracing::info!("spawn_binance_feed task spawned successfully!");
        let url = "wss://stream.binance.com:9443/ws";
        
        let price_stats: Arc<Mutex<HashMap<String, (f64, f64)>>> = Arc::new(Mutex::new(HashMap::new()));

        loop {
            tracing::info!("Connecting to Binance upstream feed...");
            
            match tokio_tungstenite::connect_async(url).await {
                Ok((mut ws_stream, _)) => {
                    tracing::info!("Connected to Binance upstream!");

                    // 50+ Top Famous Crypto Symbols (all lowercase string slices—no temps, no errors)
                    let symbols = vec![
                        "btcusdt", "ethusdt", "solusdt", "bnbusdt", "xrpusdt",
                        "adausdt", "dogeusdt", "avaxusdt", "shibusdt", "dotusdt",
                        "linkusdt", "nearusdt", "maticusdt", "uniusdt", "ltcusdt",
                        "bchusdt", "aptusdt", "icpusdt", "suiusdt", "fetusdt",
                        "renderusdt", "imxusdt", "atomusdt", "etcusdt", "ftmusdt",
                        "xlmusdt", "grtusdt", "injusdt", "arbusdt", "opusdt",
                        "ldousdt", "filusdt", "hbarusdt", "vetusdt", "mkrusdt",
                        "aaveusdt", "algousdt", "snxusdt", "thetausdt", "egldusdt",
                        "axsusdt", "sandusdt", "crvusdt", "manausdt", "atomusdt",
                        "klayusdt", "galausdt", "chzusdt", "enjusdt", "zilusdt"
                    ];

                    let subscribe_payload = serde_json::json!({
                        "method": "SUBSCRIBE",
                        "params": symbols.iter().map(|s| format!("{}@ticker", s)).collect::<Vec<_>>(),
                        "id": 1
                    });

                    if let Ok(json_string) = serde_json::to_string(&subscribe_payload) {
                        if ws_stream.send(tokio_tungstenite::tungstenite::Message::Text(json_string.into())).await.is_err() {
                            tracing::error!("Failed to send subscription payload to Binance");
                            continue;
                        }
                        tracing::info!("Subscribed to {} tickers on Binance!", symbols.len());
                    }

                    while let Some(msg) = ws_stream.next().await {
                        if let Ok(tokio_tungstenite::tungstenite::Message::Text(text)) = msg {
                            if let Ok(ticker_update) =
                                serde_json::from_str::<BinanceTickerUpdate>(&text)
                            {
                                let (Ok(price), Ok(change), Ok(change_pct), Ok(volume), Ok(turnover)) = (
                                    ticker_update.c.parse::<f64>(),
                                    ticker_update.p.parse::<f64>(),
                                    ticker_update.change_percent.parse::<f64>(),
                                    ticker_update.v.parse::<f64>(),
                                    ticker_update.q.parse::<f64>(),
                                ) else {
                                    tracing::warn!("Ignoring Binance ticker update with invalid numeric data");
                                    continue;
                                };
                                if price <= 0.0 || !price.is_finite() {
                                    tracing::warn!("Ignoring Binance ticker update with invalid price");
                                    continue;
                                }

                                let symbol_upper = ticker_update.s.to_uppercase();
                                
                                let ticker = match symbol_upper.as_str() {
                                    "BTCUSDT" => "BTC",
                                    "ETHUSDT" => "ETH",
                                    "SOLUSDT" => "SOL",
                                    "BNBUSDT" => "BNB",
                                    "XRPUSDT" => "XRP",
                                    "ADAUSDT" => "ADA",
                                    "DOGEUSDT" => "DOGE",
                                    "AVAXUSDT" => "AVAX",
                                    "SHIBUSDT" => "SHIB",
                                    "DOTUSDT" => "DOT",
                                    "LINKUSDT" => "LINK",
                                    "NEARUSDT" => "NEAR",
                                    "MATICUSDT" => "MATIC",
                                    "UNIUSDT" => "UNI",
                                    "LTCUSDT" => "LTC",
                                    "BCHUSDT" => "BCH",
                                    "APTUSDT" => "APT",
                                    "ICPUSDT" => "ICP",
                                    "SUIUSDT" => "SUI",
                                    "FETUSDT" => "FET",
                                    "RENDERUSDT" => "RENDER",
                                    "IMXUSDT" => "IMX",
                                    "ATOMUSDT" => "ATOM",
                                    "ETCUSDT" => "ETC",
                                    "FTMUSDT" => "FTM",
                                    "XLMUSDT" => "XLM",
                                    "GRTUSDT" => "GRT",
                                    "INJUSDT" => "INJ",
                                    "ARBUSDT" => "ARB",
                                    "OPUSDT" => "OP",
                                    "LDOUSDT" => "LDO",
                                    "FILUSDT" => "FIL",
                                    "HBARUSDT" => "HBAR",
                                    "VETUSDT" => "VET",
                                    "MKRUSDT" => "MKR",
                                    "AAVEUSDT" => "AAVE",
                                    "ALGOUSDT" => "ALGO",
                                    "SNXUSDT" => "SNX",
                                    "THETAUSDT" => "THETA",
                                    "EGLDUSDT" => "EGLD",
                                    "AXSUSDT" => "AXS",
                                    "SANDUSDT" => "SAND",
                                    _ => continue,
                                };
                                let Some(name) = ticker_name(ticker) else {
                                    tracing::warn!("Missing display name for ticker {ticker}");
                                    continue;
                                };

                                let (ath, atl) = {
                                    let mut stats = price_stats.lock().unwrap();
                                    let entry = stats.entry(ticker.to_string()).or_insert((price, price));
                                    if price > entry.0 { entry.0 = price; }
                                    if price < entry.1 { entry.1 = price; }
                                    *entry
                                };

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
pub fn spawn_finnhub_stock_feed(state: Arc<AppState>, api_key: String) {
    tokio::spawn(async move {
        tracing::info!("spawn_finnhub_stock_feed sequential single-ticker polling task spawned successfully!");

        let master_symbols = vec![
            "AAPL", "NVDA", "MSFT", "TSLA", "AMZN", "GOOGL", "META", "NFLX", "AMD", "INTC",
            "PLTR", "COIN", "JPM", "V", "MA", "DIS", "BA", "PYPL", "SQ", "ROKU",
            "SHOP", "SNAP", "UBER", "LYFT", "ABNB", "DASH", "PINS", "IBM", "ORCL", "CRM",
            "ADBE", "QCOM", "CSCO", "PEP", "KO", "WMT", "T", "VZ", "XOM", "CVX",
            "NKE", "MCD", "SBUX", "GE", "CAT", "JNJ", "PFE", "AXP", "SPY", "QQQ"
        ];

        let client = Client::new();
        let price_history: Arc<Mutex<HashMap<String, (f64, f64)>>> = Arc::new(Mutex::new(HashMap::new()));
        let metrics_cache: Arc<Mutex<HashMap<String, MetricDetails>>> = Arc::new(Mutex::new(HashMap::new()));

        loop {
            // 1. Check what tickers users are actually subscribed to right now
            let active_subs = {
                let registry = state.registry.lock().unwrap();
                registry.get_active_subscribers()
            };

            // 2. Filter master list to only active symbols
            let symbols_to_fetch: Vec<String> = master_symbols
                .iter()
                .map(|s| (*s).to_string())
                .filter(|s| active_subs.contains(s))
                .collect();

            // 3. If no one is watching anything, take a nap and check again later
            if symbols_to_fetch.is_empty() {
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }

            // 4. Iterate strictly one by one in round-robin order
            for symbol in symbols_to_fetch {
                let Some(name) = ticker_name(&symbol) else {
                    tracing::warn!("Missing display name for ticker {symbol}");
                    continue;
                };

                // Check if fundamental metrics are already cached for this symbol.
                // If not (first time encountered/subscribed), fetch them once and store them.
                let metric_details = {
                    let cache = metrics_cache.lock().unwrap();
                    cache.get(&symbol).cloned()
                };

                let metric_details = match metric_details {
                    Some(m) => m,
                    None => {
                        let metric_url = format!(
                            "https://finnhub.io/api/v1/stock/metric?symbol={}&metric=all&token={}",
                            symbol, api_key
                        );
                        
                        let mut fetched = MetricDetails::default();
                        if let Ok(resp) = client.get(&metric_url).send().await {
                            if let Ok(metric_resp) = resp.json::<FinnhubMetricResponse>().await {
                                fetched = metric_resp.metric;
                                metrics_cache.lock().unwrap().insert(symbol.clone(), fetched.clone());
                                tracing::info!("Fetched and cached fundamental metrics for new ticker: {symbol}");
                            }
                        }
                        fetched
                    }
                };

                // Fetch live quote (standard round-robin price poll)
                let quote_url = format!(
                    "https://finnhub.io/api/v1/quote?symbol={}&token={}",
                    symbol, api_key
                );

                if let Ok(resp) = client.get(&quote_url).send().await {
                    if let Ok(quote) = resp.json::<FinnhubQuoteResponse>().await {
                        if quote.c > 0.0 {
                            let price = quote.c;
                            
                            let (ath, atl) = {
                                let mut hist = price_history.lock().unwrap();
                                let entry = hist.entry(symbol.clone()).or_insert((price, price));
                                if price > entry.0 { entry.0 = price; }
                                if price < entry.1 { entry.1 = price; }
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
                                price,
                                change: quote.change,
                                change_pct: quote.change_pct,
                                updated_at: now,
                                volume: None,
                                avg_volume: None,
                                market_cap: metric_details.market_capitalization,
                                turnover: None,
                                turnover_rate: None,
                                pe_ratio: metric_details.pe_basic_ex_extra_ttm,
                                eps: metric_details.eps_ttm,
                                total_shares: metric_details.share_outstanding,
                                float_shares: None,
                                all_time_high: ath,
                                all_time_low: atl,
                            };

                            state.registry.lock().unwrap().publish(&symbol, msg);
                        }
                    }
                }

                // 5. Strict 1-second pause between each ticker request
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    });
}

#[derive(Deserialize)]
struct FinnhubQuoteResponse {
    #[serde(rename = "c")]
    c: f64, // Current price
    #[serde(rename = "h")]
    _h: f64, // High price of the day
    #[serde(rename = "l")]
    _l: f64, // Low price of the day
    #[serde(rename = "d")]
    change: Option<f64>,
    #[serde(rename = "dp")]
    change_pct: Option<f64>,
}

#[derive(Deserialize)]
struct BinanceTickerUpdate {
    s: String, // Symbol, e.g., "BTCUSDT"
    c: String, // Last price
    p: String, // Price change
    #[serde(rename = "P")]
    change_percent: String,
    v: String, // Base-asset volume
    q: String, // Quote-asset volume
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

    let finnhub_key = env::var("Finnhubapi").expect("Finnhubapi environment variable not set in .env!");
    tracing::info!("Loaded Finnhub API key of length: {}", finnhub_key.len());

    spawn_binance_feed(state.clone());
    spawn_finnhub_stock_feed(state.clone(), finnhub_key);

    let app = Router::new().route("/ws", get(ws_handler)).with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await.unwrap();
    tracing::info!("listening on ws://127.0.0.1:3000/ws");
    axum::serve(listener, app).await.unwrap();
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

// Takes a parsed message, updates the registry, decides the reply.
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

    // Split the connection: one half receives, one half sends.
    let (mut ws_sender, mut ws_receiver) = socket.split();

    // This connection's outgoing queue (up to 100 messages).
    let (tx, mut rx) = mpsc::channel::<ServerMessage>(100);

    // Register the connection with the entrance of its queue.
    state.registry.lock().unwrap().add_connection(id, tx.clone());

    // WRITER: takes messages from the queue, sends them as MessagePack bytes.
    let writer = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            let Ok(bytes) = rmp_serde::to_vec_named(&msg) else {
                continue;
            };
            if ws_sender.send(Message::Binary(bytes.into())).await.is_err() {
                break; // client is gone
            }
        }
    });

    // READER: listens to the client.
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
        // Replies use the same queue as price updates.
        let _ = tx.try_send(reply);
    }

    // Client left: clean up.
    state.registry.lock().unwrap().remove_connection(id);
    writer.abort();
    tracing::info!("conn {id} disconnected");
}