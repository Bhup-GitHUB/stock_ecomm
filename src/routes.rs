use std::{convert::Infallible, sync::atomic::Ordering};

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
use tokio_stream::wrappers::BroadcastStream;

use crate::{
    models::{
        AdminStateResponse, CacheStaleRequest, CheckoutResponse, ProductViewResponse,
        ReservationRecord, RestockRequest, SeedProductRequest,
    },
    state::{AppState, NORMAL_REFRESH_DELAY_MS, ZERO_STOCK_DELAY_MS},
    utils::{not_found, now_ms},
};

pub fn router(state: AppState) -> Router {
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

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({ "ok": true, "service": "stock_ecomm" }))
}

async fn get_product_view(
    Path(product_id): Path<String>,
    State(state): State<AppState>,
) -> Result<Json<ProductViewResponse>, (axum::http::StatusCode, Json<crate::models::ErrorResponse>)>
{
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
) -> Result<Json<CheckoutResponse>, (axum::http::StatusCode, Json<crate::models::ErrorResponse>)> {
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
        *slot = Some(reservation);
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

    state.mark_cache_stale(&product_id, remaining_stock).await;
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
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<crate::models::ErrorResponse>)> {
    let authoritative_stock = state
        .refresh_cache_now(&product_id)
        .await
        .ok_or_else(|| not_found("product not found"))?;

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
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<crate::models::ErrorResponse>)> {
    state
        .set_cache_frozen(&product_id, payload.frozen)
        .await
        .ok_or_else(|| not_found("product not found"))?;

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
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<crate::models::ErrorResponse>)> {
    let product = state
        .get_product(&product_id)
        .await
        .ok_or_else(|| not_found("product not found"))?;

    println!("check if restock is working for {}", product_id);
    let authoritative_stock = product
        .authoritative_stock
        .fetch_add(payload.amount, Ordering::SeqCst)
        + payload.amount;

    state
        .mark_cache_stale(&product_id, authoritative_stock)
        .await;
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
) -> Result<Json<AdminStateResponse>, (axum::http::StatusCode, Json<crate::models::ErrorResponse>)>
{
    Ok(Json(AdminStateResponse {
        products: state.snapshot_products().await,
    }))
}

async fn seed_product(
    State(state): State<AppState>,
    Json(payload): Json<SeedProductRequest>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<crate::models::ErrorResponse>)> {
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
