use std::time::{SystemTime, UNIX_EPOCH};

use axum::Json;

use crate::models::{ErrorResponse, StockCount};

const LOW_STOCK_THRESHOLD: i64 = 3;

pub fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

pub fn banner_for_stock(stock: StockCount) -> Option<String> {
    if (1..=LOW_STOCK_THRESHOLD).contains(&stock) {
        Some(format!("Only {} left!", stock))
    } else {
        None
    }
}

pub fn not_found(message: &str) -> (axum::http::StatusCode, Json<ErrorResponse>) {
    (
        axum::http::StatusCode::NOT_FOUND,
        Json(ErrorResponse {
            error: message.to_string(),
        }),
    )
}
