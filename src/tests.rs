use std::{sync::atomic::Ordering, time::Duration};

use axum::{Router, body::Body, http::Request};
use serde::Deserialize;
use tower::ServiceExt;

use crate::{
    AppState, app,
    models::{CheckoutResponse, ProductViewResponse, SeedProductRequest},
};

async fn json_response<T: for<'de> Deserialize<'de>>(router: Router, request: Request<Body>) -> T {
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
    for _ in 0..6 {
        let event = rx.recv().await.expect("event should arrive");
        event_types.push(event.event_type);
    }

    assert!(event_types.contains(&"checkout_started".to_string()));
    assert!(event_types.contains(&"lock_acquired".to_string()));
    assert!(event_types.contains(&"stock_decremented".to_string()));
    assert!(event_types.contains(&"cache_invalidated".to_string()));
    assert!(event_types.contains(&"order_confirmed".to_string()));
}
