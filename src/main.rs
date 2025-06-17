use futures::future::join_all;
use iceberg::Catalog;
use iceberg_catalog_rest::{RestCatalog, RestCatalogConfig};
use std::collections::HashMap;
use std::sync::Arc;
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
    let futures = (0..n).map(|_| {
        let catalog_clone = Arc::clone(&catalog);
        async move {
            let start = Instant::now();
            let result = catalog_clone.list_namespaces(None).await;
            let duration = start.elapsed();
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
    let mut props = HashMap::new();
    props.insert(
        "header.x-custom-version".to_string(),
        "proman-1".to_string(),
    );

    let config = RestCatalogConfig::builder()
        .uri(REST_URI.to_string())
        .props(props)
        .build();

    let catalog = RestCatalog::new(config);
    println!("Successfully configured catalog for URI: {}", REST_URI);
    let catalog = Arc::new(catalog);

    const NUM_CALLS: usize = 50;
    println!("\nStarting load test with {} parallel calls...", NUM_CALLS);

    let total_start_time = Instant::now();

    match measure_parallel_calls(catalog, NUM_CALLS).await {
        Ok(measurements) => {
            let total_duration = total_start_time.elapsed();
            println!(
                "Completed {} calls in a total of {:?}",
                NUM_CALLS, total_duration
            );
            println!("\n--- Individual Call Latencies ---");

            for (i, measurement) in measurements.iter().enumerate() {
                println!(
                    "  Call {:>2}: {:>8.2?} ({} namespaces)",
                    i + 1,
                    measurement.duration,
                    measurement.namespace_count
                );
            }

            // --- 3. Calculate and Print Statistics ---
            if !measurements.is_empty() {
                let latencies: Vec<Duration> = measurements.iter().map(|m| m.duration).collect();
                let min_latency = latencies.iter().min().unwrap();
                let max_latency = latencies.iter().max().unwrap();
                let total_latency_sum: Duration = latencies.iter().sum();
                let avg_latency = total_latency_sum / latencies.len() as u32;

                println!("\n--- Latency Statistics ---");
                println!("  Min Latency: {:?}", min_latency);
                println!("  Max Latency: {:?}", max_latency);
                println!("  Avg Latency: {:?}", avg_latency);
            }
        }
        Err(e) => {
            eprintln!("\nA test call failed, stopping analysis.");
            eprintln!("   Please check the catalog server health.");
            eprintln!("   Error: {}", e);
        }
    };
}
