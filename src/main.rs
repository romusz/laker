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

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    /// Total number of tasks (API calls) to dispatch
    #[arg(short, long, default_value_t = 100)]
    tasks: usize,

    /// Interval between dispatched tasks, in milliseconds
    #[arg(short, long, default_value_t = 10)]
    interval: u64,

    /// Timeout for each individual task, in seconds
    #[arg(short, long, default_value_t = 15)]
    timeout: u64,

    /// Add a custom HTTP header, e.g., 'X-Custom-Header:value'
    #[arg(short = 'H', long)]
    header: Vec<HeaderPair>,
}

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

#[derive(Debug)]
pub struct Measurement<T> {
    pub id: usize,
    pub duration: Duration,
    pub result: T,
}

#[derive(Debug)]
pub enum TaskError<E> {
    Timeout(usize),
    Service(usize, E),
}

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

type TaskResult<T, E> = Result<Measurement<T>, TaskError<E>>;
type Operation<T, E> = Pin<Box<dyn Future<Output = Result<T, E>> + Send>>;
type Task<T, E> = Box<dyn Future<Output = TaskResult<T, E>> + Send>;

async fn dispatch_tasks<T, E, F>(
    num_tasks: usize,
    interval_between_tasks: Duration,
    task_timeout: Duration,
    operation_factory: F,
    tx: mpsc::Sender<Task<T, E>>,
) where
    T: fmt::Debug + Send + 'static,
    E: fmt::Debug + Send + 'static,
    F: Fn(usize) -> Operation<T, E> + Send + Sync + 'static,
{
    let rps = 1000.0 / interval_between_tasks.as_millis() as f64;
    println!(
        "\nStarting load test: dispatching {} tasks with {:?} interval (~{:.1} RPS)...",
        num_tasks, interval_between_tasks, rps
    );

    for id in 0..num_tasks {
        let inner_operation_future = operation_factory(id);

        let task_for_channel = async move {
            let start = Instant::now(); // Start the timer
            let result = inner_operation_future.await;
            let duration = start.elapsed();

            match timeout(task_timeout, async { result }).await {
                Ok(Ok(data)) => Ok(Measurement {
                    id,
                    duration,
                    result: data,
                }),
                Ok(Err(service_error)) => Err(TaskError::Service(id, service_error)),
                Err(_) => Err(TaskError::Timeout(id)),
            }
        };

        let boxed_task: Task<T, E> = Box::new(task_for_channel);
        if tx.send(boxed_task).await.is_err() {
            eprintln!("Error: results processor shut down unexpectedly.");
            break;
        }
        tokio::time::sleep(interval_between_tasks).await;
    }
}

async fn process_results<T, E>(
    mut rx: mpsc::Receiver<Task<T, E>>,
    total_tasks: usize,
) -> Vec<Measurement<T>>
where
    T: fmt::Debug,
    E: fmt::Debug,
{
    let mut tasks = FuturesUnordered::new();
    let mut successful_measurements = Vec::new();
    let mut tasks_processed = 0;

    println!("\n--- Live Test Results (Completion Order) ---");

    loop {
        tokio::select! {
            Some(task) = rx.recv() => tasks.push(Pin::from(task)),

            Some(result) = tasks.next() => {
                let remaining = total_tasks - tasks_processed - 1;
                print!("[Remaining: {:>3}] ", remaining);
                tasks_processed += 1;

                match result {
                    Ok(measurement) => {
                        println!(
                            "✅ [SUCCESS] Request: {:<4} Latency: {:>8.2?}, Result: {:?}",
                            measurement.id, measurement.duration, measurement.result
                        );
                        successful_measurements.push(measurement);
                    }
                    Err(TaskError::Service(id, e)) => println!("❌ [SERVICE ERROR] Request: {:<4} {:?}", id, e),
                    Err(TaskError::Timeout(id)) => println!("⏰ [TIMEOUT] Request: {:<4}", id),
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

async fn report_final_statistics<T>(
    processor_handle: JoinHandle<Vec<Measurement<T>>>,
    total_tasks: usize,
) where
    T: fmt::Debug,
{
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

    let operation_factory = move |id: usize| {
        let catalog_clone = Arc::clone(&catalog);
        Box::pin(async move {
            let result = catalog_clone.list_namespaces(None).await;
            result
        }) as Operation<Vec<iceberg::NamespaceIdent>, iceberg::Error>
    };

    let (tx, rx) = mpsc::channel(args.tasks);
    let processor_handle = tokio::spawn(process_results(rx, args.tasks));

    let dispatch_interval = Duration::from_millis(args.interval);
    let task_timeout = Duration::from_secs(args.timeout);

    dispatch_tasks(
        args.tasks,
        dispatch_interval,
        task_timeout,
        operation_factory,
        tx,
    )
    .await;

    report_final_statistics(processor_handle, args.tasks).await;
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
