use clap::Parser;
use futures::FutureExt;
use futures::future::BoxFuture;
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use iceberg_catalog_rest::{RestCatalog, RestCatalogConfig};
use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant, timeout};

/// Builds an OperationFn closure from an async fn.
/// - `$async_fn`: the async fn to call.
/// - `($($arg:ident),*)`: the arguments to capture (each must be `Clone`)
macro_rules! make_op {
    (
        $async_fn:path,
        ($($arg:ident),*)
    ) => {
        {
            $(let $arg = $arg.clone(); )*
            move || {
                $(let $arg = $arg.clone(); )*
                $async_fn($($arg),*).boxed()
            }
        }
    };
}

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    /// Total number of tasks (API calls) to dispatch
    #[arg(short, long, default_value_t = 100)]
    num_tasks: usize,

    /// Interval between dispatched tasks, in milliseconds
    #[arg(short, long, default_value_t = 10)]
    interval: u64,

    /// Timeout for each individual task, in seconds
    #[arg(short, long, default_value_t = 70)]
    timeout: u64,

    /// Add a custom HTTP header, e.g., 'X-Custom-Header:value'
    #[arg(short = 'H', long = "header")]
    headers: Vec<HeaderPair>,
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
    Service(usize, Duration, E),
}

type TaskResult<T, E> = Result<Measurement<T>, TaskError<E>>;
type Operation<T, E> = BoxFuture<'static, Result<T, E>>;
pub trait OperationFn<T, E>: Fn() -> Operation<T, E> + Send + Sync + 'static {}
impl<T, E, F> OperationFn<T, E> for F where F: Fn() -> Operation<T, E> + Send + Sync + 'static {}

async fn dispatch_tasks<T, E, F>(
    num_tasks: usize,
    task_interval: Duration,
    task_timeout: Duration,
    operation_fn: F,
    task_result_tx: mpsc::Sender<TaskResult<T, E>>,
) where
    T: fmt::Debug + Send + 'static,
    E: fmt::Debug + Send + 'static,
    F: OperationFn<T, E>,
{
    let rps = 1000.0 / task_interval.as_millis() as f64;
    println!(
        "\n--- Dispatching {} tasks with {:?} interval ({:.1} RPS) and {:?} timeout ---",
        num_tasks, task_interval, rps, task_timeout
    );

    let mut spawned_count = 0;
    for id in 1..=num_tasks {
        let operation_fut = operation_fn();
        let task_result_tx = task_result_tx.clone();
        tokio::spawn(async move {
            let start = Instant::now();
            let result = match timeout(task_timeout, operation_fut).await {
                Ok(Ok(val)) => {
                    let duration = start.elapsed();
                    Ok(Measurement { id, duration, result: val })
                },
                Ok(Err(err)) => {
                    let duration = start.elapsed();
                    Err(TaskError::Service(id, duration, err))
                },
                Err(_) => {
                    let duration = start.elapsed();
                    Err(TaskError::Timeout(id))
                }
            };
            
            if let Err(send_err) = task_result_tx.send(result).await {
                eprintln!("Failed to send result for task {}: {:?}", id, send_err);
            }
        });
        spawned_count += 1;
        if !task_interval.is_zero() {
            tokio::time::sleep(task_interval).await;
        }
    }
    println!("Successfully spawned {} tasks", spawned_count);
}

async fn report_task_results<T, E>(
    mut rx: mpsc::Receiver<TaskResult<T, E>>,
    mut num_tasks: usize,
) -> Vec<Measurement<T>>
where
    T: fmt::Debug,
    E: fmt::Debug,
{
    let mut measurements = Vec::with_capacity(num_tasks);
    let initial_tasks = num_tasks;
    let mut received_count = 0;
    
    while let Some(result) = rx.recv().await {
        received_count += 1;
        num_tasks -= 1;
        match result {
            Ok(measurement) => {
                println!(
                    "[SUCCESS] Request: {:>5}\tRemaining: {:>5}\tLatency: {:>8.2?}\tResult: {:?}",
                    measurement.id, num_tasks, measurement.duration, measurement.result
                );
                measurements.push(measurement);
            }
            Err(TaskError::Service(id, duration, error)) => {
                eprintln!(
                    "[ERROR]   Request: {:>5}\tRemaining: {:>5}\tLatency: {:>8.2?}\tError:  {:?}",
                    id, num_tasks, duration, error
                );
            }
            Err(TaskError::Timeout(id)) => {
                eprintln!("[TIMEOUT] Request: {:>5}\tRemaining: {:>5}", id, num_tasks);
            }
        }
        
        // Log progress every 10 results
        if received_count % 10 == 0 {
            println!("Reporter: received {}/{} results", received_count, initial_tasks);
        }
        
        if num_tasks == 0 {
            break;
        }
    }
    println!("Reporter: received {}/{} total results", received_count, initial_tasks);
    measurements
}

fn report_final_statistics<T>(
    measurements: Vec<Measurement<T>>,
    total_tasks: usize,
    task_interval: Duration,
) where
    T: fmt::Debug,
{
    println!("DEBUG: Entering report_final_statistics with {} measurements", measurements.len());
    if !measurements.is_empty() {
        println!("DEBUG: Calculating success ratio...");
        let success_ratio = measurements.len() as f64 / total_tasks as f64;
        let rps = 1000.0 / task_interval.as_millis() as f64;
        println!(
            "\n--- Final statistics for {} successful calls ({:.2}%) at {:.1} RPS ---",
            measurements.len(),
            success_ratio * 100.0,
            rps
        );

        println!("DEBUG: Extracting latencies...");
        let mut latencies: Vec<Duration> = measurements.iter().map(|m| m.duration).collect();
        println!("DEBUG: Sorting {} latencies...", latencies.len());
        latencies.sort();
        println!("DEBUG: Latencies sorted, calculating statistics...");

        println!("DEBUG: Getting min/max latencies...");
        let min_latency = latencies.first().unwrap();
        let max_latency = latencies.last().unwrap();
        println!("DEBUG: Calculating sum and average...");
        let total_latency_sum: Duration = latencies.iter().sum();
        let avg_latency = total_latency_sum / latencies.len() as u32;

        println!("DEBUG: Calculating P99...");
        let p99_position = 0.99 * (latencies.len() - 1) as f64;
        let p99_latency = if p99_position.fract() == 0.0 {
            println!("DEBUG: P99 exact position");
            latencies[p99_position as usize]
        } else {
            println!("DEBUG: P99 interpolation");
            let lower_index = p99_position.floor() as usize;
            let upper_index = p99_position.ceil() as usize;
            let weight = p99_position.fract();
            let lower_val = latencies[lower_index].as_nanos() as f64;
            let upper_val = latencies[upper_index].as_nanos() as f64;
            let interpolated_nanos = lower_val + weight * (upper_val - lower_val);
            Duration::from_nanos(interpolated_nanos as u64)
        };

        println!("DEBUG: Printing final results...");
        println!("  Min Latency: {:?}", min_latency);
        println!("  Avg Latency: {:?}", avg_latency);
        println!("  P99 Latency: {:?}", p99_latency);
        println!("  Max Latency: {:?}", max_latency);
        println!("DEBUG: All prints completed");
    } else {
        println!("\nNo calls succeeded, no final statistics to display.");
    }
    println!("DEBUG: Exiting report_final_statistics");
}

fn new_iceberg_catalog(uri: &str, headers: Vec<HeaderPair>) -> Arc<RestCatalog> {
    let mut props = HashMap::new();
    for header in headers {
        props.insert(header.key, header.value);
    }
    let config = RestCatalogConfig::builder()
        .uri(uri.into())
        .props(props)
        .build();
    println!("Catalog URI: {}", uri);
    Arc::new(RestCatalog::new(config))
}

async fn iceberg_list_namespaces(
    catalog: Arc<RestCatalog>,
    parent: Option<Arc<NamespaceIdent>>,
) -> Result<usize, iceberg::Error> {
    let list = catalog.list_namespaces(parent.as_deref()).await?;
    Ok(list.len())
}

async fn iceberg_list_tables(
    catalog: Arc<RestCatalog>,
    namespace: Arc<NamespaceIdent>,
) -> Result<usize, iceberg::Error> {
    let tables = catalog.list_tables(&namespace).await?;
    Ok(tables.len())
}

async fn iceberg_load_table(
    catalog: Arc<RestCatalog>,
    table_ident: Arc<TableIdent>,
) -> Result<Option<u64>, iceberg::Error> {
    let table = catalog.load_table(&*table_ident).await?;
    let result = table
        .metadata()
        .current_snapshot()
        .and_then(|s| s.summary().additional_properties.get("total-files-size"))
        .and_then(|v| v.parse().ok());
    Ok(result)
}

#[tokio::main]
async fn main() {
    const REST_URI: &str = "https://lakehouse-gateway.us1.staging.dog/internal/catalog";
    let args = Args::parse();
    let catalog = new_iceberg_catalog(REST_URI, args.headers);

    let ns_ident = Arc::new(NamespaceIdent::new("dna".into()));
    let ns_ident_opt: Option<Arc<NamespaceIdent>> = None; // Some(ns_ident.clone());
    let table_ident = Arc::new(TableIdent::new(
        ns_ident.as_ref().clone(),
        "census_inverted".into(),
    ));

    let operation =
        // make_op!(iceberg_list_namespaces, (catalog, ns_ident_opt));
        // make_op!(iceberg_list_tables, (catalog, ns_ident));
        make_op!(iceberg_load_table, (catalog, table_ident));

    let task_interval = Duration::from_millis(args.interval);
    let task_timeout = Duration::from_secs(args.timeout);

    let (tx, rx) = mpsc::channel(args.num_tasks);
    let reporter = tokio::spawn(report_task_results(rx, args.num_tasks));

    dispatch_tasks(args.num_tasks, task_interval, task_timeout, operation, tx).await;
    println!("All tasks dispatched, waiting for results...");

    // Add timeout to reporter - wait maximum of task_timeout + 30 seconds for all results
    let reporter_timeout = task_timeout + Duration::from_secs(30);
    let measurements = match timeout(reporter_timeout, reporter).await {
        Ok(result) => result.expect("reporter panicked"),
        Err(_) => {
            eprintln!("Reporter timed out after {:?}, some tasks may still be running", reporter_timeout);
            Vec::new()
        }
    };
    println!("Reporter completed with {} measurements", measurements.len());
    println!("--- {} tasks are done ---", args.num_tasks);
    
    println!("Starting final statistics calculation...");
    report_final_statistics(measurements, args.num_tasks, task_interval);
    println!("Final statistics completed, exiting...");
    
    // Force exit since background HTTP tasks might keep the runtime alive
    std::process::exit(0);
}
