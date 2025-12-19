use hyper::{
    service::{make_service_fn, service_fn},
    Body, Request, Response, Server,
};
use std::{convert::Infallible, net::SocketAddr};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use tracing::info;
use tokio::sync::Semaphore;

const MAX_IN_FLIGHT: usize = 100;


#[derive(Clone)]
struct Metrics {
    in_flight: Arc<AtomicUsize>,
    completed: Arc<AtomicU64>,
}

async fn handler(
    _req: Request<Body>,
    semaphore: Arc<Semaphore>,
    metrics: Metrics,
) -> Result<Response<Body>, Infallible> {
    
    // wait until a slot is available
    let _permit = semaphore.acquire().await.unwrap();

    // request starts
    metrics.in_flight.fetch_add(1, Ordering::Relaxed);

    // simulate work (I/O, CPU, upstream call, etc.)
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    let response = Response::new(Body::from("ok"));

    // request ends
    metrics.in_flight.fetch_sub(1, Ordering::Relaxed);
    metrics.completed.fetch_add(1, Ordering::Relaxed);

    Ok(response)

}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let semaphore = Arc::new(Semaphore::new(MAX_IN_FLIGHT));

    let metrics = Metrics {
        in_flight: Arc::new(AtomicUsize::new(0)),
        completed: Arc::new(AtomicU64::new(0)),
    };
    let metrics_clone = metrics.clone();

    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
        let mut last_completed = 0u64;

        loop {
            interval.tick().await;

            let completed = metrics_clone.completed.load(Ordering::Relaxed);
            let in_flight = metrics_clone.in_flight.load(Ordering::Relaxed);

            let rps = completed - last_completed;
            last_completed = completed;

            tracing::info!(
                rps,
                in_flight,
                total_completed = completed,
                "server load"
            );
        }
    });


    

    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));

    let make_svc = make_service_fn(move |_| {
        let metrics = metrics.clone();
        let semaphore = semaphore.clone();

        async move {
            Ok::<_, Infallible>(service_fn(move |req| {
                handler(req, semaphore.clone(), metrics.clone())
            }))
        }
    });


    let server = Server::bind(&addr).serve(make_svc);

    info!("listening on http://{}", addr);

    if let Err(e) = server.await {
        eprintln!("server error: {}", e);
    }
}
