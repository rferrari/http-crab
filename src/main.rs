use hyper::{
    service::{make_service_fn, service_fn},
    Body, Request, Response, Server,
};
use std::{
    convert::Infallible,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::sync::Semaphore;
use tracing::info;

const MAX_IN_FLIGHT: usize = 100;
const WORK_DELAY_MS: u64 = 5;

#[derive(Clone)]
struct Metrics {
    in_flight: Arc<AtomicUsize>,
    completed: Arc<AtomicU64>,
}

/// Ensures in_flight is always decremented, even on panic / early return
struct InFlightGuard {
    metrics: Metrics,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.metrics.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.metrics.completed.fetch_add(1, Ordering::Relaxed);
    }
}

async fn handler(
    _req: Request<Body>,
    semaphore: Arc<Semaphore>,
    metrics: Metrics,
) -> Result<Response<Body>, Infallible> {
    // Wait for available concurrency slot
    let _permit = semaphore.acquire().await.unwrap();

    // Request starts
    metrics.in_flight.fetch_add(1, Ordering::Relaxed);
    let _guard = InFlightGuard {
        metrics: metrics.clone(),
    };

    // Simulate real work (I/O, DB, upstream call, etc.)
    tokio::time::sleep(std::time::Duration::from_millis(WORK_DELAY_MS)).await;

    Ok(Response::new(Body::from("ok")))
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let semaphore = Arc::new(Semaphore::new(MAX_IN_FLIGHT));

    let metrics = Metrics {
        in_flight: Arc::new(AtomicUsize::new(0)),
        completed: Arc::new(AtomicU64::new(0)),
    };

    // Metrics sampler (1s)
    {
        let metrics = metrics.clone();
        tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(std::time::Duration::from_secs(1));
            let mut last_completed = 0u64;

            loop {
                interval.tick().await;

                let completed = metrics.completed.load(Ordering::Relaxed);
                let in_flight = metrics.in_flight.load(Ordering::Relaxed);
                let rps = completed - last_completed;
                last_completed = completed;

                if in_flight == MAX_IN_FLIGHT {
                    tracing::warn!("server saturated");
                }

                tracing::info!(
                    rps,
                    in_flight,
                    total_completed = completed,
                    "server load"
                );
            }
        });
    }

    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));

    let make_svc = make_service_fn(move |_| {
        let semaphore = semaphore.clone();
        let metrics = metrics.clone();

        async move {
            Ok::<_, Infallible>(service_fn(move |req| {
                handler(req, semaphore.clone(), metrics.clone())
            }))
        }
    });

    info!("listening on http://{}", addr);

    let server = Server::bind(&addr).serve(make_svc);

    if let Err(e) = server.await {
        eprintln!("server error: {}", e);
    }
}
