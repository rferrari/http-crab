use hyper::{
    service::{make_service_fn, service_fn},
    Uri, Body, Request, Response, Server,
};
use std::{
    env,
    convert::Infallible,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::sync::Semaphore;
use tracing::info;

// use tokio::fs;
// use hyper::header::CONTENT_TYPE;


/*
    ===========================
    CONFIGURATION CONSTANTS
    ===========================

    MAX_IN_FLIGHT:
    Maximum number of requests allowed to be processed at the same time.

    Why?
    - Prevents overload
    - Adds backpressure
    - Protects CPU, memory, DB, upstream services

    This is one of the most important concepts in server design.
*/
const MAX_IN_FLIGHT: usize = 100;

/*
    Simulated work duration per request.

    We add an artificial delay to:
    - Make concurrency visible
    - Simulate real I/O (DB, HTTP, disk, etc.)
*/
const WORK_DELAY_MS: u64 = 5;

/*
    ===========================
    METRICS (ATOMIC STATE)
    ===========================

    Atomics are used here because:
    - These are simple counters
    - Very frequent updates
    - No complex logic
    - Must be fast
*/
#[derive(Clone)]
struct Metrics {
    // Number of requests currently being processed
    in_flight: Arc<AtomicUsize>,

    // Total number of completed requests
    completed: Arc<AtomicU64>,
}

/*
    ===========================
    RAII GUARD (PANIC-SAFE)
    ===========================

    This struct exists ONLY to run code when it is dropped.

    Why?
    - Ensures counters are updated even if:
        * handler returns early
        * future is cancelled
        * panic occurs

    This pattern is EXTREMELY common in Rust.
*/
struct InFlightGuard {
    metrics: Metrics,
}

/*
    Drop is automatically called when the guard goes out of scope.

    That means:
    - request finished
    - request aborted
    - future cancelled

    Either way, metrics stay correct.
*/
impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.metrics.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.metrics.completed.fetch_add(1, Ordering::Relaxed);
    }
}

fn parse_target() -> (Uri, SocketAddr) {
    // Read URL from env
    let uri: Uri = dbg!(
        env::var("TARGET_URL")
            .expect("TARGET_URL not set")
            .parse()
            .expect("TARGET_URL must be a valid URI")
    );

    // Extract host
    let host = uri
        .host()
        .expect("TARGET_URL must include a host");

    // Extract port (or default based on scheme)
    let port = uri.port_u16().unwrap_or_else(|| {
        match uri.scheme_str() {
            Some("https") => 443,
            Some("http") => 80,
            _ => panic!("Unsupported URI scheme"),
        }
    });

    // Build SocketAddr
    let addr: SocketAddr = format!("{host}:{port}")
        .parse()
        .expect("Invalid host or port");

    dbg!(&addr);

    (uri, addr)
}


fn render_metrics(metrics: &Metrics) -> String {
    let in_flight = metrics.in_flight.load(Ordering::Relaxed);
    let completed = metrics.completed.load(Ordering::Relaxed);

    format!(
        "http_in_flight {}\nhttp_requests_total {}\n",
        in_flight,
        completed
    )
}

/*
    ===========================
    REQUEST HANDLER
    ===========================

    This function handles ONE HTTP request.

    Everything inside runs concurrently for many requests.
*/
async fn handler(
    req: Request<Body>,
    semaphore: Arc<Semaphore>,
    metrics: Metrics,
) -> Result<Response<Body>, Infallible> {
    // Fast-path for metrics: no semaphore, no delay
    if req.uri().path() == "/metrics" {
        let body = render_metrics(&metrics);
        return Ok(Response::new(Body::from(body)));
    }

    // Serve HTML at /
    if req.uri().path() == "/" {
        match tokio::fs::read_to_string("www/index.html").await {
            Ok(html) => {
                let mut resp = Response::new(Body::from(html));
                resp.headers_mut().insert(
                    hyper::header::CONTENT_TYPE,
                    hyper::header::HeaderValue::from_static("text/html; charset=utf-8"),
                );
                return Ok(resp);
            }
            Err(_) => {
                return Ok(
                    Response::builder()
                        .status(500)
                        .body(Body::from("Failed to load HTML"))
                        .unwrap()
                );
            }
        }
    }
    
    /*
        --------------------------------
        SEMAPHORE = CONCURRENCY LIMIT
        --------------------------------

        This line:
        - Waits until a permit is available
        - If none available, request WAITS (backpressure)
        - No busy-waiting
        - No spinning
        - No crashes

        Mental model:
        "You need a ticket to enter the server"
    */
    let _permit = semaphore.acquire().await.unwrap();

    /*
        Request officially starts here.

        Atomic is perfect:
        - Simple increment
        - No locking
        - Very fast
    */
    metrics.in_flight.fetch_add(1, Ordering::Relaxed);

    /*
        Create the guard.

        Why?
        - Guarantees decrement happens later
        - No matter how we exit this function
    */
    let _guard = InFlightGuard {
        metrics: metrics.clone(),
    };

    /*
        --------------------------------
        SIMULATED WORK
        --------------------------------

        This sleep represents:
        - database query
        - upstream HTTP call
        - disk I/O
        - heavy computation

        Important:
        - This is async sleep
        - Does NOT block the thread
        - Other requests can run
    */
    tokio::time::sleep(std::time::Duration::from_millis(WORK_DELAY_MS)).await;

    /*
        We DO NOT manually decrement counters here.

        Why?
        - Guard will do it automatically
        - Cleaner
        - Safer
    */

    Ok(Response::new(Body::from("ok")))
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();

    /*
        Initializes structured logging.

        RUST_LOG=info will control verbosity.
    */
    tracing_subscriber::fmt::init();

    /*
        --------------------------------
        SEMAPHORE CREATION
        --------------------------------

        ONE semaphore shared by ALL requests.

        Why Arc?
        - Many tasks need access
        - Shared ownership
    */
    let semaphore = Arc::new(Semaphore::new(MAX_IN_FLIGHT));

    /*
        Initialize metrics.

        Atomics start at zero.
    */
    let metrics = Metrics {
        in_flight: Arc::new(AtomicUsize::new(0)),
        completed: Arc::new(AtomicU64::new(0)),
    };

    /*
        --------------------------------
        METRICS SAMPLER TASK
        --------------------------------

        Runs in the background.
        Samples once per second.
        DOES NOT affect request handling.
    */
    {
        let metrics = metrics.clone();

        tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(std::time::Duration::from_secs(1));

            let mut last_completed = 0u64;
            let mut last_logged_rps = 0u64;
            let mut last_logged_in_flight = 0usize;
            let mut last_saturated = false;

            loop {
                interval.tick().await;

                let completed = metrics.completed.load(Ordering::Relaxed);
                let in_flight = metrics.in_flight.load(Ordering::Relaxed);

                let rps = completed - last_completed;
                last_completed = completed;

                let saturated = in_flight == MAX_IN_FLIGHT;

                let should_log =
                    rps != last_logged_rps ||
                    in_flight != last_logged_in_flight ||
                    saturated != last_saturated;

                if should_log {
                    if saturated {
                        tracing::warn!("server saturated");
                    }

                    tracing::info!(
                        rps,
                        in_flight,
                        total_completed = completed,
                        "server load"
                    );

                    last_logged_rps = rps;
                    last_logged_in_flight = in_flight;
                    last_saturated = saturated;
                }
            }
        });
    }

    /*
        --------------------------------
        HTTP SERVER SETUP
        --------------------------------
    */
    // let addr = SocketAddr::from(([127, 0, 0, 1], 3000));
    let (uri, addr) = parse_target();

    /*
        make_service_fn is called per connection.
        service_fn is called per request.

        We CLONE Arc references:
        - cheap
        - safe
        - no copying of data
    */
    let make_svc = make_service_fn(move |_| {
        let semaphore = semaphore.clone();
        let metrics = metrics.clone();

        async move {
            Ok::<_, Infallible>(service_fn(move |req| {
                handler(req, semaphore.clone(), metrics.clone())
            }))
        }
    });

    info!("listening on {}", uri);

    let server = Server::bind(&addr).serve(make_svc);

    /*
        Await server forever (until Ctrl+C)
    */
    if let Err(e) = server.await {
        eprintln!("server error: {}", e);
    }
}
