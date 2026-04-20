use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::sync::{Mutex, RwLock, broadcast};

use crate::{
    models::{
        CacheEntry, InventoryEvent, ProductId, ReservationRecord, SeedProductRequest, StockCount,
    },
    utils::{banner_for_stock, now_ms},
};

pub const NORMAL_REFRESH_DELAY_MS: u64 = 900;
pub const ZERO_STOCK_DELAY_MS: u64 = 25;

#[derive(Clone)]
pub struct AppState {
    pub products: Arc<RwLock<HashMap<ProductId, Arc<ProductRuntime>>>>,
    pub events_tx: broadcast::Sender<InventoryEvent>,
    pub reservation_seq: Arc<AtomicU64>,
}

pub struct ProductRuntime {
    pub id: ProductId,
    pub name: String,
    pub authoritative_stock: AtomicI64,
    pub checkout_lock: Mutex<()>,
    pub reservation: RwLock<Option<ReservationRecord>>,
    pub cache: RwLock<CacheEntry>,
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

    pub async fn get_product(&self, product_id: &str) -> Option<Arc<ProductRuntime>> {
        self.products.read().await.get(product_id).cloned()
    }

    pub async fn ensure_product(&self, request: SeedProductRequest) {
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

    pub async fn emit_event(&self, event_type: &str, product_id: &str, message: Option<String>) {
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

    pub async fn schedule_cache_refresh(&self, product_id: ProductId, delay_ms: u64, force: bool) {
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

    pub async fn snapshot_products(&self) -> Vec<crate::models::ProductStateResponse> {
        let products = self.products.read().await;
        let mut out = Vec::with_capacity(products.len());

        for product in products.values() {
            out.push(crate::models::ProductStateResponse {
                product_id: product.id.clone(),
                name: product.name.clone(),
                authoritative_stock: product.authoritative_stock.load(Ordering::SeqCst),
                cache: product.cache.read().await.clone(),
                reservation: product.reservation.read().await.clone(),
            });
        }

        out
    }

    pub async fn mark_cache_stale(&self, product_id: &str, stock: StockCount) {
        if let Some(product) = self.get_product(product_id).await {
            let mut cache = product.cache.write().await;
            cache.cache_stale = true;
            cache.stale_from_source = Some(stock);
        }
    }

    pub async fn refresh_cache_now(&self, product_id: &str) -> Option<StockCount> {
        let product = self.get_product(product_id).await?;
        let authoritative_stock = product.authoritative_stock.load(Ordering::SeqCst);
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

        Some(authoritative_stock)
    }

    pub async fn set_cache_frozen(&self, product_id: &str, frozen: bool) -> Option<StockCount> {
        let product = self.get_product(product_id).await?;
        let authoritative_stock = product.authoritative_stock.load(Ordering::SeqCst);
        let mut cache = product.cache.write().await;

        println!("check if cache stale toggle is working for {}", product_id);
        cache.frozen = frozen;
        cache.cache_stale = frozen || cache.display_stock != authoritative_stock;
        cache.stale_from_source = if cache.cache_stale {
            Some(authoritative_stock)
        } else {
            None
        };

        Some(authoritative_stock)
    }
}
