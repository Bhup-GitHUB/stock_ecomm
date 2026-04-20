mod models;
mod routes;
mod state;
mod utils;

#[cfg(test)]
mod tests;

pub use state::AppState;

use axum::Router;
use routes::router;

pub fn app(state: AppState) -> Router {
    router(state)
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
