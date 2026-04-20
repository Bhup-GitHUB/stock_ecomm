use serde::{Deserialize, Serialize};

pub type ProductId = String;
pub type StockCount = i64;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CacheEntry {
    pub display_stock: StockCount,
    pub banner: Option<String>,
    pub is_approximate: bool,
    pub cache_stale: bool,
    pub frozen: bool,
    pub last_refreshed_at_ms: u128,
    pub stale_from_source: Option<StockCount>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReservationRecord {
    pub reservation_id: u64,
    pub product_id: ProductId,
    pub reserved_qty: StockCount,
    pub created_at_ms: u128,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InventoryEvent {
    pub event_type: String,
    pub product_id: ProductId,
    pub cached_stock: StockCount,
    pub authoritative_stock: StockCount,
    pub timestamp_ms: u128,
    pub message: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProductViewResponse {
    pub product_id: ProductId,
    pub name: String,
    pub cached_stock: StockCount,
    pub authoritative_hint: Option<StockCount>,
    pub banner: Option<String>,
    pub is_approximate: bool,
    pub cache_stale: bool,
    pub frozen: bool,
    pub last_refreshed_at_ms: u128,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CheckoutResponse {
    pub success: bool,
    pub product_id: ProductId,
    pub remaining_stock: StockCount,
    pub order_status: String,
    pub message: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProductStateResponse {
    pub product_id: ProductId,
    pub name: String,
    pub authoritative_stock: StockCount,
    pub cache: CacheEntry,
    pub reservation: Option<ReservationRecord>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AdminStateResponse {
    pub products: Vec<ProductStateResponse>,
}

#[derive(Debug, Deserialize)]
pub struct RestockRequest {
    pub amount: StockCount,
}

#[derive(Debug, Deserialize)]
pub struct CacheStaleRequest {
    pub frozen: bool,
}

#[derive(Debug, Deserialize)]
pub struct SeedProductRequest {
    pub product_id: ProductId,
    pub name: String,
    pub stock: StockCount,
}

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub error: String,
}
