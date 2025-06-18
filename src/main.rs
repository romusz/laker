use clap::Parser;
use futures::{StreamExt, stream::FuturesUnordered};
use iceberg::Catalog;
use iceberg_catalog_rest::{RestCatalog, RestCatalogConfig};
use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;

#[derive(Debug, PartialEq)]
pub enum HeaderParseError {
    InvalidFormat,
}

impl fmt::Display for HeaderParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HeaderParseError::InvalidFormat => {
                write!(f, "Invalid header format, expected 'key:value'")
            }
        }
    }
}

impl Error for HeaderParseError {}

#[derive(Debug, Clone)]
pub struct HeaderPair {
    pub key: String,
    pub value: String,
}

impl FromStr for HeaderPair {
    type Err = HeaderParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let parts: Vec<&str> = s.splitn(2, ':').collect();
        if parts.len() == 2 {
            Ok(HeaderPair {
                key: parts[0].trim().into(),
                value: parts[1].trim().into(),
            })
        } else {
            Err(HeaderParseError::InvalidFormat)
        }
    }
}

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(short, long, default_value_t = 100)]
    calls: usize,
    #[arg(short, long, default_value_t = 10)]
    interval: u64,
    #[arg(short, long, default_value_t = 65)]
    timeout: u64,
    #[arg(short = 'H', long)]
    header: Vec<HeaderPair>,
}

#[derive(Debug, Copy, Clone)]
pub struct Measurement {
    pub id: usize,
    pub duration: Duration,
    pub result_count: usize,
}

#[derive(Debug)]
pub enum LoadTestError {
    Timeout(usize),
    Service(usize, iceberg::Error),
}

type TaskResult = Result<Measurement, LoadTestError>;
type Task = Pin<Box<dyn Future<Output = TaskResult> + Send>>;

fn create_catalog(uri: &str, headers: Vec<HeaderPair>) -> Arc<RestCatalog> {
    let mut props = HashMap::new();
    for header in headers {
        props.insert(header.key, header.value);
    }
    let config = RestCatalogConfig::builder()
        .uri(uri.into())
        .props(props)
        .build();
    println!("Successfully configured catalog for URI: {}", uri);
    Arc::new(RestCatalog::new(config))
}

async fn dispatch_tasks(
    num_calls: usize,
    interval: Duration,
    call_timeout: Duration,
    catalog: Arc<RestCatalog>,
    tx: mpsc::Sender<Task>,
) {
    let rps = 1000.0 / interval.as_millis() as f64;
    println!(
        "\nStarting load test: dispatching {} calls with {:?} interval (~{:.1} RPS)...",
        num_calls, interval, rps
    );

    // Use the loop counter as the task ID
    for id in 0..num_calls {
        let catalog_clone = Arc::clone(&catalog);

        let task = async move {
            let inner_task = async move {
                let start = Instant::now();
                let result = catalog_clone.list_namespaces(None).await;
                let duration = start.elapsed();
                // Pass the id into the Measurement struct
                result.map(|namespaces| Measurement {
                    id,
                    duration,
                    result_count: namespaces.len(),
                })
            };

            match timeout(call_timeout, inner_task).await {
                Ok(Ok(measurement)) => Ok(measurement),
                Ok(Err(service_error)) => Err(LoadTestError::Service(id, service_error)),
                Err(_) => Err(LoadTestError::Timeout(id)),
            }
        };

        let boxed_task: Task = Box::pin(task);
        if tx.send(boxed_task).await.is_err() {
            eprintln!("Error: results processor shut down unexpectedly.");
            break;
        }
        tokio::time::sleep(interval).await;
    }
}

async fn process_results(mut rx: mpsc::Receiver<Task>, total_tasks: usize) -> Vec<Measurement> {
    let mut tasks = FuturesUnordered::new();
    let mut successful_measurements = Vec::new();
    let mut tasks_processed = 0;

    println!("\n--- Live Test Results (Completion Order) ---");

    loop {
        tokio::select! {
            Some(task) = rx.recv() => tasks.push(task),

            Some(result) = tasks.next() => {
                let remaining = total_tasks - tasks_processed - 1;
                print!("[Remaining: {:>3}] ", remaining);
                tasks_processed += 1;

                match result {
                    Ok(measurement) => {
                        // Print the task ID to see which request finished.
                        println!(
                            "[SUCCESS] Request: {:<4} Latency: {:>8.2?}, Result count: {}",
                            measurement.id, measurement.duration, measurement.result_count
                        );
                        successful_measurements.push(measurement);
                    }
                    Err(LoadTestError::Service(id, e)) => println!("[SERVICE ERROR] Request: {:<4} {}", id, e),
                    Err(LoadTestError::Timeout(id)) => println!("[TIMEOUT] Request: {:<4}", id),
                }
            },
            else => break,
        }
    }
    println!(
        "------------------------------------------\nAll {} tasks have concluded.",
        total_tasks
    );
    successful_measurements
}

async fn report_final_statistics(
    processor_handle: JoinHandle<Vec<Measurement>>,
    total_tasks: usize,
) {
    match processor_handle.await {
        Ok(measurements) => {
            if !measurements.is_empty() {
                let success_ratio = measurements.len() as f64 / total_tasks as f64;
                println!(
                    "\n--- Final Statistics for {} Successful Calls ({:.2}%) ---",
                    measurements.len(),
                    success_ratio * 100.0
                );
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

                println!("  Min Latency: {:?}", min_latency);
                println!("  Avg Latency: {:?}", avg_latency);
                println!("  P99 Latency: {:?}", p99_latency);
                println!("  Max Latency: {:?}", max_latency);
            } else {
                println!("\nNo calls succeeded, no final statistics to display.");
            }
        }
        Err(e) => eprintln!("Processor task panicked: {}", e),
    }
}

#[tokio::main]
async fn main() {
    const REST_URI: &str = "https://lakehouse-gateway.us1.staging.dog/internal/catalog";
    let args = Args::parse();
    let catalog = create_catalog(REST_URI, args.header);
    let (tx, rx) = mpsc::channel(args.calls);
    let processor_handle = tokio::spawn(process_results(rx, args.calls));
    let dispatch_interval = Duration::from_millis(args.interval);
    let call_timeout = Duration::from_secs(args.timeout);
    dispatch_tasks(args.calls, dispatch_interval, call_timeout, catalog, tx).await;
    report_final_statistics(processor_handle, args.calls).await;
}
