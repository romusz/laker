use futures::future::join_all;
use futures::stream::{FuturesUnordered, StreamExt};
use iceberg::Catalog;
use iceberg_catalog_rest::{RestCatalog, RestCatalogConfig};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, Instant};
use tokio::time::timeout;

static REST_URI: &str = "https://lakehouse-gateway.us1.staging.dog/internal/catalog";

pub async fn count_namespaces_in_parallel<C: Catalog>(
    catalog: Arc<C>,
    n: usize,
) -> Result<Vec<usize>, iceberg::Error> {
    let futures = (0..n).map(|_| {
        let catalog_clone = Arc::clone(&catalog);
        async move {
            let result = catalog_clone.list_namespaces(None).await;
            result.map(|namespaces| namespaces.len())
        }
    });
    let results = join_all(futures).await;
    results.into_iter().collect()
}

pub async fn measure_parallel_calls<C: Catalog>(
    catalog: Arc<C>,
    n: usize,
) -> Result<Vec<CallMeasurement>, iceberg::Error> {
    let idx = Arc::new(AtomicU16::new(1));
    let futures = (0..n).map(|_| {
        let catalog_clone = Arc::clone(&catalog);
        let idx_clone = Arc::clone(&idx);
        async move {
            let start = Instant::now();
            let result = catalog_clone.list_namespaces(None).await;
            let duration = start.elapsed();
            let end = chrono::Local::now().format("%H:%M:%S%.3f").to_string();
            let idx = idx_clone.fetch_add(1, Ordering::Relaxed);
            println!("Request: {idx:02} completed in {duration:?}\tat {end}");
            result.map(|namespaces| CallMeasurement {
                duration,
                namespace_count: namespaces.len(),
            })
        }
    });
    let results = join_all(futures).await;
    results.into_iter().collect()
}

// The struct to hold the result of each measurement.
#[derive(Debug, Copy, Clone)]
pub struct CallMeasurement {
    pub duration: Duration,
    pub namespace_count: usize,
}

// The incremental parallel measurement function from our previous discussion.
pub async fn measure_parallel_calls_incrementally<C: Catalog>(
    catalog: Arc<C>,
    n: usize,
    call_timeout: Duration,
) -> Result<Vec<CallMeasurement>, iceberg::Error> {
    let mut tasks = FuturesUnordered::new();
    let mut successful_measurements = Vec::with_capacity(n);

    for _ in 0..n {
        let catalog_clone = Arc::clone(&catalog);
        let task = async move {
            let start = Instant::now();
            let result = catalog_clone.list_namespaces(None).await;
            let duration = start.elapsed();
            result.map(|namespaces| CallMeasurement {
                duration,
                namespace_count: namespaces.len(),
            })
        };
        tasks.push(timeout(call_timeout, task));
    }

    println!("\n--- Live Test Results ---");
    let initial_task_count = tasks.len();

    while let Some(result) = tasks.next().await {
        let remaining = tasks.len();
        print!("[Tasks remaining: {:>3}] ", remaining);

        match result {
            Ok(Ok(measurement)) => {
                println!("[SUCCESS] Latency: {:>8.2?}", measurement.duration);
                successful_measurements.push(measurement);
            }
            Ok(Err(iceberg_error)) => {
                println!("[SERVICE ERROR] {}", iceberg_error);
            }
            Err(_) => {
                println!("[TIMEOUT] Task exceeded the {:?} limit.", call_timeout);
            }
        }
    }

    println!(
        "-------------------------\nAll {} tasks have concluded.",
        initial_task_count
    );
    Ok(successful_measurements)
}

#[tokio::main]
async fn main() {
    const CALL_TIMEOUT: Duration = Duration::from_secs(75);

    let args: Vec<String> = std::env::args().collect();
    if args.len() != 2 {
        eprintln!("Usage: {} <number_of_calls>", args[0]);
        std::process::exit(1);
    }

    let num_calls: usize = match args[1].parse() {
        Ok(n) if n > 0 => n,
        _ => {
            eprintln!("Error: number of calls must be a positive integer.");
            std::process::exit(1);
        }
    };

    let mut props = HashMap::new();
    props.insert(
        "header.x-load-test-version".to_string(),
        "proman-1".to_string(),
    );

    let config = RestCatalogConfig::builder()
        .uri(REST_URI.to_string())
        .props(props)
        .build();

    let catalog = Arc::new(RestCatalog::new(config));
    println!("Successfully configured catalog for URI: {}", REST_URI);

    println!(
        "\nStarting load test with {} parallel calls ({} timeout each)...",
        num_calls,
        HumanDuration(CALL_TIMEOUT)
    );

    match measure_parallel_calls_incrementally(catalog, num_calls, CALL_TIMEOUT).await {
        Ok(measurements) => {
            println!(
                "\nLoad test finished. Final statistics for {} successful calls:",
                measurements.len()
            );

            if !measurements.is_empty() {
                let mut latencies: Vec<Duration> =
                    measurements.iter().map(|m| m.duration).collect();
                latencies.sort();

                let min_latency = latencies.first().unwrap();
                let max_latency = latencies.last().unwrap();
                let total_latency_sum: Duration = latencies.iter().sum();
                let avg_latency = total_latency_sum / latencies.len() as u32;

                let p99_position = 0.99 * (latencies.len() - 1) as f64;
                let p99_latency = if p99_position.fract() == 0.0 {
                    latencies[p99_position as usize]
                } else {
                    let lower_index = p99_position.floor() as usize;
                    let upper_index = p99_position.ceil() as usize;
                    let weight = p99_position.fract();
                    let lower_val = latencies[lower_index].as_nanos() as f64;
                    let upper_val = latencies[upper_index].as_nanos() as f64;
                    let interpolated_nanos = lower_val + weight * (upper_val - lower_val);
                    Duration::from_nanos(interpolated_nanos as u64)
                };

                println!("\n--- Latency Statistics ---");
                println!("  Min Latency: {:?}", min_latency);
                println!("  Avg Latency: {:?}", avg_latency);
                println!("  P99 Latency: {:?}", p99_latency);
                println!("  Max Latency: {:?}", max_latency);
            } else {
                println!("\nNo calls succeeded, no final statistics to display.");
            }
        }
        Err(e) => {
            // This error is for the harness itself, not individual call errors.
            eprintln!("\nAn unexpected harness error occurred: {}", e);
        }
    };
}

struct HumanDuration(Duration);
impl std::fmt::Display for HumanDuration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let secs = self.0.as_secs();
        if secs >= 1 {
            write!(f, "{}s", secs)
        } else {
            write!(f, "{}ms", self.0.as_millis())
        }
    }
}
