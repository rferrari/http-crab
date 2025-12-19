use hyper::{Client, Uri};
use std::sync::Arc;
use tokio::task;
use tracing::info;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let client = Arc::new(Client::new());
    let uri: Uri = "http://127.0.0.1:3000".parse().unwrap();

    let concurrency = 500;
    let requests_per_task = 100;

    info!(
        concurrency,
        requests_per_task,
        "starting load test"
    );

    let mut handles = Vec::new();

    for _ in 0..concurrency {
        let client = client.clone();
        let uri = uri.clone();

        handles.push(task::spawn(async move {
            for _ in 0..requests_per_task {
                let _ = client.get(uri.clone()).await;
            }
        }));
    }

    for h in handles {
        let _ = h.await;
    }

    info!("load test completed");
}
