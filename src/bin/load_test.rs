use hyper::{Client, Uri};
use std::sync::Arc;
use tokio::task;
use tracing::info;
use std::env;

#[tokio::main] // Starts a Tokio async runtime and makes `main` async
async fn main() {
    // Load variables from .env into the process environment
    // If the file doesn't exist, it fails silently (which is fine).
    dotenvy::dotenv().ok();

    // Initialize structured logging (tracing)
    // Without this, `info!` logs would not appear.
    tracing_subscriber::fmt::init();

    // Create a Hyper HTTP client
    // Hyper's Client is:
    // - Cheap to clone internally
    // - Thread-safe
    // - Designed to be reused for many requests
    //
    // We wrap it in Arc so it can be shared safely
    // across multiple async tasks running in parallel.
    let client = Arc::new(Client::new());

    // Parse the target URL into a `Uri`
    // `Uri` is an owned, immutable type.
    // We will clone it later because each task
    // needs its own owned copy.
    let uri: Uri = dbg!(
        env::var("LOAD_TEST_TARGET_URL")
            .expect("LOAD_TEST_TARGET_URL not set")
            .parse()
            .expect("LOAD_TEST_TARGET_URL must be a valid URI")
    );

    // Configuration for the load test
    // - env::var returns a String
    // - parse::<i32>() converts it to an integer
    // - dbg! prints and returns the value
    let concurrency: i32 = dbg!(
        env::var("CONCURRENCY")
            .expect("CONCURRENCY not set")
            .parse()
            .expect("CONCURRENCY must be a number")
    );

    // Read REQUESTS_PER_TASK from environment
    let requests_per_task: i32 = dbg!(
        env::var("REQUESTS_PER_TASK")
            .expect("REQUESTS_PER_TASK not set")
            .parse()
            .expect("REQUESTS_PER_TASK must be a number")
    );

    // Log the configuration
    info!(
        concurrency,
        requests_per_task,
        "starting load test"
    );

    // Vector to keep track of all spawned tasks
    // We store JoinHandles here so we can wait for them later.
    let mut handles = Vec::new();

    // Spawn `concurrency` number of async tasks
    for _ in 0..concurrency {
        // Clone the Arc
        // This does NOT clone the HTTP client itself.
        // It only increments the reference counter.
        //
        // Each task now owns its own Arc<Client>,
        // satisfying the `'static` requirement of tokio::spawn.
        let client = client.clone();

        // Clone the Uri
        // This gives the task an owned value instead of a reference,
        // which avoids lifetime issues in async code.
        let uri = uri.clone();

        // Spawn a background async task
        //
        // `async move` means:
        // - Move `client` and `uri` into the task
        // - The task fully owns them
        //
        // This is REQUIRED because tokio::spawn
        // may run the task on another thread
        // or after the current scope ends.
        handles.push(task::spawn(async move {
            // Each task sends multiple HTTP requests
            for _ in 0..requests_per_task {
                // `client.get` takes ownership of `Uri`
                // so we clone it for each request.
                //
                // This sends the HTTP request asynchronously.
                // We ignore the response here (`let _ =`)
                // because this is just a load test.
                let _ = client.get(uri.clone()).await;
            }
        }));
    }

    // Wait for all tasks to complete
    //
    // This ensures the program does not exit early
    // while tasks are still running.
    for h in handles {
        let _ = h.await;
    }

    // Final log when everything is done
    info!("load test completed");
}
