use futures::future::join_all;
use iceberg::Catalog;
use iceberg_catalog_rest::{RestCatalog, RestCatalogConfig};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, Instant};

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

// Define the struct to hold the result of each measurement.
#[derive(Debug)]
pub struct CallMeasurement {
    pub duration: Duration,
    pub namespace_count: usize,
}

// The new parallel measurement function.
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

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 2 {
        eprintln!("Usage: {} <number_of_calls>", args[0]);
        std::process::exit(1);
    }

    let num_calls: usize = match args[1].parse() {
        Ok(n) => n,
        Err(_) => {
            eprintln!("Error: number of calls must be a positive integer");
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

    let catalog = RestCatalog::new(config);
    println!("Successfully configured catalog for URI: {}", REST_URI);
    let catalog = Arc::new(catalog);

    println!("\nStarting load test with {} parallel calls...", num_calls);

    let total_start_time = Instant::now();

    match measure_parallel_calls(catalog, num_calls).await {
        Ok(measurements) => {
            let total_duration = total_start_time.elapsed();
            println!(
                "Completed {} calls in a total of {:?}",
                num_calls, total_duration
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
            }
        }
        Err(e) => {
            eprintln!("\nA test call failed, stopping analysis.");
            eprintln!("   Please check the catalog server health.");
            eprintln!("   Error: {}", e);
        }
    };
}
