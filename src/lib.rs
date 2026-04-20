use std::{
    collections::HashMap,
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    extract::{Path, State},
    response::{
        IntoResponse,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use futures::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock, broadcast};
use tokio_stream::wrappers::BroadcastStream;

const LOW_STOCK_THRESHOLD: i64 = 3;
const NORMAL_REFRESH_DELAY_MS: u64 = 900;
const ZERO_STOCK_DELAY_MS: u64 = 25;

pub type ProductId = String;
pub type StockCount = i64;

#[derive(Clone)]
pub struct AppState {
    products: Arc<RwLock<HashMap<ProductId, Arc<ProductRuntime>>>>,
    events_tx: broadcast::Sender<InventoryEvent>,
    reservation_seq: Arc<AtomicU64>,
}

struct ProductRuntime {
    id: ProductId,
    name: String,
    authoritative_stock: AtomicI64,
    checkout_lock: Mutex<()>,
    reservation: RwLock<Option<ReservationRecord>>,
    cache: RwLock<CacheEntry>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CacheEntry {
    display_stock: StockCount,
    banner: Option<String>,
    is_approximate: bool,
    cache_stale: bool,
    frozen: bool,
    last_refreshed_at_ms: u128,
    stale_from_source: Option<StockCount>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReservationRecord {
    reservation_id: u64,
    product_id: ProductId,
    reserved_qty: StockCount,
    created_at_ms: u128,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InventoryEvent {
    event_type: String,
    product_id: ProductId,
    cached_stock: StockCount,
    authoritative_stock: StockCount,
    timestamp_ms: u128,
    message: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProductViewResponse {
    product_id: ProductId,
    name: String,
    cached_stock: StockCount,
    authoritative_hint: Option<StockCount>,
    banner: Option<String>,
    is_approximate: bool,
    cache_stale: bool,
    frozen: bool,
    last_refreshed_at_ms: u128,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CheckoutResponse {
    success: bool,
    product_id: ProductId,
    remaining_stock: StockCount,
    order_status: String,
    message: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProductStateResponse {
    product_id: ProductId,
    name: String,
    authoritative_stock: StockCount,
    cache: CacheEntry,
    reservation: Option<ReservationRecord>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AdminStateResponse {
    products: Vec<ProductStateResponse>,
}

#[derive(Debug, Deserialize)]
pub struct RestockRequest {
    amount: StockCount,
}

#[derive(Debug, Deserialize)]
pub struct CacheStaleRequest {
    frozen: bool,
}

#[derive(Debug, Deserialize)]
pub struct SeedProductRequest {
    product_id: ProductId,
    name: String,
    stock: StockCount,
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

impl AppState {
    pub fn new_demo() -> Self {
        let (events_tx, _) = broadcast::channel(256);

        let demo_product = Arc::new(ProductRuntime {
            id: "lipstick-drop".to_string(),
            name: "Hot Drop Lipstick".to_string(),
            authoritative_stock: AtomicI64::new(5),
            checkout_lock: Mutex::new(()),
            reservation: RwLock::new(None),
            cache: RwLock::new(CacheEntry {
                display_stock: 3,
                banner: banner_for_stock(3),
                is_approximate: true,
                cache_stale: true,
                frozen: false,
                last_refreshed_at_ms: now_ms(),
                stale_from_source: Some(5),
            }),
        });

        let mut products = HashMap::new();
        products.insert(demo_product.id.clone(), demo_product);

        Self {
            products: Arc::new(RwLock::new(products)),
            events_tx,
            reservation_seq: Arc::new(AtomicU64::new(1)),
        }
    }

    async fn get_product(&self, product_id: &str) -> Option<Arc<ProductRuntime>> {
        self.products.read().await.get(product_id).cloned()
    }

    async fn ensure_product(&self, request: SeedProductRequest) {
        let runtime = Arc::new(ProductRuntime {
            id: request.product_id.clone(),
            name: request.name,
            authoritative_stock: AtomicI64::new(request.stock),
            checkout_lock: Mutex::new(()),
            reservation: RwLock::new(None),
            cache: RwLock::new(CacheEntry {
                display_stock: request.stock,
                banner: banner_for_stock(request.stock),
                is_approximate: true,
                cache_stale: false,
                frozen: false,
                last_refreshed_at_ms: now_ms(),
                stale_from_source: None,
            }),
        });

        self.products
            .write()
            .await
            .insert(request.product_id, runtime);
    }

    async fn emit_event(&self, event_type: &str, product_id: &str, message: Option<String>) {
        if let Some(product) = self.get_product(product_id).await {
            let cached_stock = product.cache.read().await.display_stock;
            let authoritative_stock = product.authoritative_stock.load(Ordering::SeqCst);
            let _ = self.events_tx.send(InventoryEvent {
                event_type: event_type.to_string(),
                product_id: product_id.to_string(),
                cached_stock,
                authoritative_stock,
                timestamp_ms: now_ms(),
                message,
            });
        }
    }

    async fn schedule_cache_refresh(&self, product_id: ProductId, delay_ms: u64, force: bool) {
        let state = self.clone();

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;

            if let Some(product) = state.get_product(&product_id).await {
                let authoritative_stock = product.authoritative_stock.load(Ordering::SeqCst);
                let mut cache = product.cache.write().await;

                if cache.frozen && !force {
                    println!("check if cache freeze is still active for {}", product_id);
                    cache.cache_stale = true;
                    cache.stale_from_source = Some(authoritative_stock);
                    drop(cache);
                    state
                        .emit_event(
                            "cache_refresh_skipped",
                            &product_id,
                            Some("cache is frozen on purpose".to_string()),
                        )
                        .await;
                    return;
                }

                println!("check if cache refresh is working for {}", product_id);
                cache.display_stock = authoritative_stock;
                cache.banner = banner_for_stock(authoritative_stock);
                cache.cache_stale = false;
                cache.last_refreshed_at_ms = now_ms();
                cache.stale_from_source = None;
                drop(cache);

                state
                    .emit_event(
                        "cache_refreshed",
                        &product_id,
                        Some(format!("cache synced after {}ms delay", delay_ms)),
                    )
                    .await;
            }
        });
    }
}

pub fn app(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/products/{id}", get(get_product_view))
        .route("/checkout/{id}/buy", post(buy_product))
        .route("/admin/products", post(seed_product))
        .route("/admin/products/{id}/cache/refresh", post(refresh_cache))
        .route("/admin/products/{id}/cache/stale", post(set_cache_stale))
        .route("/admin/products/{id}/restock", post(restock_product))
        .route("/admin/state", get(get_admin_state))
        .route("/events", get(sse_events))
        .with_state(state)
}

pub async fn run_server() {
    let state = AppState::new_demo();
    let router = app(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000")
        .await
        .expect("bind should work");

    println!("check if server is running on 127.0.0.1:3000");
    axum::serve(listener, router)
        .await
        .expect("server should run");
}

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({ "ok": true, "service": "stock_ecomm" }))
}

async fn get_product_view(
    Path(product_id): Path<String>,
    State(state): State<AppState>,
) -> Result<Json<ProductViewResponse>, (axum::http::StatusCode, Json<ErrorResponse>)> {
    state
        .emit_event(
            "product_viewed",
            &product_id,
            Some("discovery read is coming from cache".to_string()),
        )
        .await;

    let product = state
        .get_product(&product_id)
        .await
        .ok_or_else(|| not_found("product not found"))?;

    let cache = product.cache.read().await.clone();

    Ok(Json(ProductViewResponse {
        product_id,
        name: product.name.clone(),
        cached_stock: cache.display_stock,
        authoritative_hint: cache.stale_from_source,
        banner: cache.banner,
        is_approximate: cache.is_approximate,
        cache_stale: cache.cache_stale,
        frozen: cache.frozen,
        last_refreshed_at_ms: cache.last_refreshed_at_ms,
    }))
}

async fn buy_product(
    Path(product_id): Path<String>,
    State(state): State<AppState>,
) -> Result<Json<CheckoutResponse>, (axum::http::StatusCode, Json<ErrorResponse>)> {
    let product = state
        .get_product(&product_id)
        .await
        .ok_or_else(|| not_found("product not found"))?;

    println!("check if checkout starts for {}", product_id);
    state
        .emit_event(
            "checkout_started",
            &product_id,
            Some("buy flow entered strict path".to_string()),
        )
        .await;

    let _guard = product.checkout_lock.lock().await;

    println!("check if lock is working for product {}", product_id);
    state
        .emit_event(
            "lock_acquired",
            &product_id,
            Some("per sku checkout lock acquired".to_string()),
        )
        .await;

    let current_stock = product.authoritative_stock.load(Ordering::SeqCst);
    if current_stock <= 0 {
        println!("check if sold out branch is working for {}", product_id);
        state
            .emit_event(
                "checkout_failed",
                &product_id,
                Some("authoritative stock already at zero".to_string()),
            )
            .await;

        return Ok(Json(CheckoutResponse {
            success: false,
            product_id,
            remaining_stock: 0,
            order_status: "rejected".to_string(),
            message: "sold out at checkout".to_string(),
        }));
    }

    let reservation_id = state.reservation_seq.fetch_add(1, Ordering::SeqCst);
    let reservation = ReservationRecord {
        reservation_id,
        product_id: product_id.clone(),
        reserved_qty: 1,
        created_at_ms: now_ms(),
    };

    {
        let mut slot = product.reservation.write().await;
        *slot = Some(reservation.clone());
    }

    state
        .emit_event(
            "stock_reserved",
            &product_id,
            Some(format!("reservation {} created", reservation_id)),
        )
        .await;

    println!("check if atomic decrement is working for {}", product_id);
    let remaining_stock = product.authoritative_stock.fetch_sub(1, Ordering::SeqCst) - 1;

    state
        .emit_event(
            "stock_decremented",
            &product_id,
            Some(format!("remaining stock {}", remaining_stock)),
        )
        .await;

    {
        let mut cache = product.cache.write().await;
        cache.cache_stale = true;
        cache.stale_from_source = Some(remaining_stock);
    }

    state
        .emit_event(
            "cache_invalidated",
            &product_id,
            Some("discovery cache marked stale".to_string()),
        )
        .await;

    if remaining_stock == 0 {
        println!(
            "check if zero stock fast path is working for {}",
            product_id
        );
        state
            .emit_event(
                "zero_stock_fast_path",
                &product_id,
                Some("forcing immediate invalidation fanout".to_string()),
            )
            .await;
        state
            .schedule_cache_refresh(product_id.clone(), ZERO_STOCK_DELAY_MS, true)
            .await;
    } else {
        state
            .schedule_cache_refresh(product_id.clone(), NORMAL_REFRESH_DELAY_MS, false)
            .await;
    }

    {
        let mut slot = product.reservation.write().await;
        *slot = None;
    }

    state
        .emit_event(
            "order_confirmed",
            &product_id,
            Some("checkout completed".to_string()),
        )
        .await;

    Ok(Json(CheckoutResponse {
        success: true,
        product_id,
        remaining_stock,
        order_status: "confirmed".to_string(),
        message: "order confirmed from strict checkout path".to_string(),
    }))
}

async fn refresh_cache(
    Path(product_id): Path<String>,
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<ErrorResponse>)> {
    let product = state
        .get_product(&product_id)
        .await
        .ok_or_else(|| not_found("product not found"))?;

    let authoritative_stock = product.authoritative_stock.load(Ordering::SeqCst);
    {
        let mut cache = product.cache.write().await;
        println!(
            "check if manual cache refresh is working for {}",
            product_id
        );
        cache.display_stock = authoritative_stock;
        cache.banner = banner_for_stock(authoritative_stock);
        cache.cache_stale = false;
        cache.last_refreshed_at_ms = now_ms();
        cache.stale_from_source = None;
    }

    state
        .emit_event(
            "cache_refreshed",
            &product_id,
            Some("manual refresh requested".to_string()),
        )
        .await;

    Ok(Json(serde_json::json!({
        "ok": true,
        "product_id": product_id,
        "display_stock": authoritative_stock
    })))
}

async fn set_cache_stale(
    Path(product_id): Path<String>,
    State(state): State<AppState>,
    Json(payload): Json<CacheStaleRequest>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<ErrorResponse>)> {
    let product = state
        .get_product(&product_id)
        .await
        .ok_or_else(|| not_found("product not found"))?;

    let authoritative_stock = product.authoritative_stock.load(Ordering::SeqCst);
    {
        let mut cache = product.cache.write().await;
        println!("check if cache stale toggle is working for {}", product_id);
        cache.frozen = payload.frozen;
        cache.cache_stale = payload.frozen || cache.display_stock != authoritative_stock;
        cache.stale_from_source = if cache.cache_stale {
            Some(authoritative_stock)
        } else {
            None
        };
    }

    state
        .emit_event(
            "cache_mode_changed",
            &product_id,
            Some(format!("cache frozen {}", payload.frozen)),
        )
        .await;

    Ok(Json(serde_json::json!({
        "ok": true,
        "product_id": product_id,
        "frozen": payload.frozen
    })))
}

async fn restock_product(
    Path(product_id): Path<String>,
    State(state): State<AppState>,
    Json(payload): Json<RestockRequest>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<ErrorResponse>)> {
    let product = state
        .get_product(&product_id)
        .await
        .ok_or_else(|| not_found("product not found"))?;

    println!("check if restock is working for {}", product_id);
    let authoritative_stock = product
        .authoritative_stock
        .fetch_add(payload.amount, Ordering::SeqCst)
        + payload.amount;

    {
        let mut cache = product.cache.write().await;
        cache.cache_stale = true;
        cache.stale_from_source = Some(authoritative_stock);
    }

    state
        .emit_event(
            "restocked",
            &product_id,
            Some(format!("restocked by {}", payload.amount)),
        )
        .await;

    state
        .schedule_cache_refresh(product_id.clone(), NORMAL_REFRESH_DELAY_MS, false)
        .await;

    Ok(Json(serde_json::json!({
        "ok": true,
        "product_id": product_id,
        "authoritative_stock": authoritative_stock
    })))
}

async fn get_admin_state(
    State(state): State<AppState>,
) -> Result<Json<AdminStateResponse>, (axum::http::StatusCode, Json<ErrorResponse>)> {
    let products = state.products.read().await;
    let mut out = Vec::with_capacity(products.len());

    for product in products.values() {
        out.push(ProductStateResponse {
            product_id: product.id.clone(),
            name: product.name.clone(),
            authoritative_stock: product.authoritative_stock.load(Ordering::SeqCst),
            cache: product.cache.read().await.clone(),
            reservation: product.reservation.read().await.clone(),
        });
    }

    Ok(Json(AdminStateResponse { products: out }))
}

async fn seed_product(
    State(state): State<AppState>,
    Json(payload): Json<SeedProductRequest>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<ErrorResponse>)> {
    println!(
        "check if seed product is working for {}",
        payload.product_id
    );
    let product_id = payload.product_id.clone();
    state.ensure_product(payload).await;
    state
        .emit_event(
            "product_seeded",
            &product_id,
            Some("product added to in memory store".to_string()),
        )
        .await;

    Ok(Json(serde_json::json!({
        "ok": true,
        "product_id": product_id
    })))
}

async fn sse_events(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let stream =
        BroadcastStream::new(state.events_tx.subscribe()).filter_map(|result| async move {
            match result {
                Ok(event) => {
                    let payload = serde_json::to_string(&event).ok()?;
                    Some(Ok(Event::default()
                        .event(event.event_type.clone())
                        .data(payload)))
                }
                Err(_) => None,
            }
        });

    Sse::new(stream).keep_alive(KeepAlive::default())
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

fn banner_for_stock(stock: StockCount) -> Option<String> {
    if (1..=LOW_STOCK_THRESHOLD).contains(&stock) {
        Some(format!("Only {} left!", stock))
    } else {
        None
    }
}

fn not_found(message: &str) -> (axum::http::StatusCode, Json<ErrorResponse>) {
    (
        axum::http::StatusCode::NOT_FOUND,
        Json(ErrorResponse {
            error: message.to_string(),
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    async fn json_response<T: for<'de> Deserialize<'de>>(
        router: Router,
        request: Request<Body>,
    ) -> T {
        let response = router.oneshot(request).await.expect("request should work");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body should read");
        serde_json::from_slice(&body).expect("json should decode")
    }

    #[tokio::test]
    async fn product_view_returns_cached_stock() {
        let state = AppState::new_demo();
        let router = app(state);

        let response: ProductViewResponse = json_response(
            router,
            Request::builder()
                .uri("/products/lipstick-drop")
                .method("GET")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await;

        assert_eq!(response.cached_stock, 3);
        assert!(response.cache_stale);
        assert_eq!(response.authoritative_hint, Some(5));
    }

    #[tokio::test]
    async fn checkout_keeps_stale_read_before_refresh() {
        let state = AppState::new_demo();
        let router = app(state.clone());

        let checkout: CheckoutResponse = json_response(
            router.clone(),
            Request::builder()
                .uri("/checkout/lipstick-drop/buy")
                .method("POST")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await;

        assert!(checkout.success);
        assert_eq!(checkout.remaining_stock, 4);

        let product: ProductViewResponse = json_response(
            router,
            Request::builder()
                .uri("/products/lipstick-drop")
                .method("GET")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await;

        assert_eq!(product.cached_stock, 3);
        assert!(product.cache_stale);
        assert_eq!(product.authoritative_hint, Some(4));
        assert_eq!(
            state
                .get_product("lipstick-drop")
                .await
                .expect("product exists")
                .authoritative_stock
                .load(Ordering::SeqCst),
            4
        );
    }

    #[tokio::test]
    async fn concurrent_checkout_only_allows_one_last_unit() {
        let state = AppState::new_demo();
        state
            .ensure_product(SeedProductRequest {
                product_id: "last-unit".to_string(),
                name: "Last Unit Tee".to_string(),
                stock: 1,
            })
            .await;

        let router = app(state.clone());
        let req_a = Request::builder()
            .uri("/checkout/last-unit/buy")
            .method("POST")
            .body(Body::empty())
            .expect("request should build");
        let req_b = Request::builder()
            .uri("/checkout/last-unit/buy")
            .method("POST")
            .body(Body::empty())
            .expect("request should build");

        let fut_a = json_response::<CheckoutResponse>(router.clone(), req_a);
        let fut_b = json_response::<CheckoutResponse>(router, req_b);
        let (a, b) = tokio::join!(fut_a, fut_b);

        let success_count = [a.success, b.success].into_iter().filter(|ok| *ok).count();
        assert_eq!(success_count, 1);
        assert_eq!(
            state
                .get_product("last-unit")
                .await
                .expect("product exists")
                .authoritative_stock
                .load(Ordering::SeqCst),
            0
        );
    }

    #[tokio::test]
    async fn zero_stock_fast_path_refreshes_cache() {
        let state = AppState::new_demo();
        state
            .ensure_product(SeedProductRequest {
                product_id: "fast-path".to_string(),
                name: "Fast Path Shoe".to_string(),
                stock: 1,
            })
            .await;

        let router = app(state.clone());
        let _: CheckoutResponse = json_response(
            router,
            Request::builder()
                .uri("/checkout/fast-path/buy")
                .method("POST")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await;

        tokio::time::sleep(Duration::from_millis(100)).await;

        let product = state
            .get_product("fast-path")
            .await
            .expect("product exists");
        let cache = product.cache.read().await.clone();
        assert_eq!(cache.display_stock, 0);
        assert!(!cache.cache_stale);
    }

    #[tokio::test]
    async fn frozen_cache_skips_normal_refresh_after_restock() {
        let state = AppState::new_demo();
        let router = app(state.clone());

        let _: serde_json::Value = json_response(
            router.clone(),
            Request::builder()
                .uri("/admin/products/lipstick-drop/cache/stale")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"frozen":true}"#))
                .expect("request should build"),
        )
        .await;

        let _: serde_json::Value = json_response(
            router,
            Request::builder()
                .uri("/admin/products/lipstick-drop/restock")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"amount":2}"#))
                .expect("request should build"),
        )
        .await;

        tokio::time::sleep(Duration::from_millis(1000)).await;

        let product = state
            .get_product("lipstick-drop")
            .await
            .expect("product exists");
        let cache = product.cache.read().await.clone();
        assert_eq!(cache.display_stock, 3);
        assert!(cache.cache_stale);
        assert_eq!(cache.stale_from_source, Some(7));
    }

    #[tokio::test]
    async fn emits_events_for_buy_flow() {
        let state = AppState::new_demo();
        let mut rx = state.events_tx.subscribe();
        let router = app(state);

        let _: CheckoutResponse = json_response(
            router,
            Request::builder()
                .uri("/checkout/lipstick-drop/buy")
                .method("POST")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await;

        let mut event_types = Vec::new();
        for _ in 0..5 {
            let event = rx.recv().await.expect("event should arrive");
            event_types.push(event.event_type);
        }

        assert!(event_types.contains(&"checkout_started".to_string()));
        assert!(event_types.contains(&"lock_acquired".to_string()));
        assert!(event_types.contains(&"stock_decremented".to_string()));
        assert!(event_types.contains(&"cache_invalidated".to_string()));
        assert!(event_types.contains(&"order_confirmed".to_string()));
    }
}
